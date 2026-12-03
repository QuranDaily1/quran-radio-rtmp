#!/usr/bin/env python3
"""Telegram Quran-radio streamer via RTMP (no UDP, no voice-call media).

Why RTMP and not PyTgCalls: the media connection of a normal voice-chat
join is UDP, and some hosts block outbound UDP entirely. An RTMP live
stream is plain TCP (port 443, looks like HTTPS), so this runs on free
hosts that only allow web traffic (Render/Koyeb free tier, ...).

How it works:
  1. Pyrogram (MTProto over TCP) makes sure the channel has a live
     stream: GetFullChannel -> CreateGroupCall(rtmp_stream=True) if none.
  2. GetGroupCallStreamRtmpUrl gives rtmps://... + a stream key.
  3. ffmpeg reads the radio stream and pushes it to that RTMP endpoint.
  4. A supervisor restarts ffmpeg (and recreates the call if it died).
  5. A tiny HTTP server on $PORT answers health checks so the free host
     sees a live web service (and an uptime monitor can ping it).

Config: env vars win, files are the fallback (same layout as voicebot.py):
  API_ID, API_HASH, CHAT_ID, OWNER_ID, STREAM_URL, SESSION_STRING
  (SESSION_STRING = output of export_session_string, used when deploying
  where the session file cannot be copied in; SESSION_B64 = base64 of
  voicebot.session is the fallback)
Files: config.json (api_id/api_hash/chat_id/owner_id),
       playlist.json (first item's url is the stream),
       voicebot.session (the login).

Control: the owner (Mo) sends commands in a private chat with this account:
  /play <url>  switch the stream now
  /stop        stop streaming and end the live call
  /start       start streaming again
  /status      what is playing
"""
import asyncio
import base64
import json
import logging
import os
import random
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from pyrogram import Client, filters, idle
from pyrogram.raw.functions.channels import GetFullChannel
from pyrogram.raw.functions.phone import (
    CreateGroupCall,
    DiscardGroupCall,
    GetGroupCallStreamRtmpUrl,
)

WORKDIR = os.path.dirname(os.path.abspath(__file__))
CONFIG = os.path.join(WORKDIR, "config.json")
PLAYLIST = os.path.join(WORKDIR, "playlist.json")
SESSION = os.path.join(WORKDIR, "voicebot.session")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("rtmp-streamer")


def egress_proxy():
    """HTTP egress proxy, only when the environment provides one.

    This VM tunnels MTProto through its HTTP egress proxy; on a normal
    host no proxy vars are set and Pyrogram connects directly.
    """
    from urllib.parse import urlparse
    url = os.environ.get("https_proxy") or os.environ.get("http_proxy")
    if not url:
        return None
    u = urlparse(url)
    if not u.hostname:
        return None
    return {"scheme": "http", "hostname": u.hostname, "port": u.port or 3128,
            "username": u.username, "password": u.password}


def load_json(path, default):
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    return default


def save_json(path, data):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)


class Streamer:
    def __init__(self):
        cfg = load_json(CONFIG, {})
        self.api_id = int(os.environ.get("API_ID", cfg.get("api_id", 0)))
        self.api_hash = os.environ.get("API_HASH", cfg.get("api_hash", ""))
        self.chat_id = int(os.environ.get("CHAT_ID", cfg.get("chat_id", 0)))
        self.owner_id = int(os.environ.get("OWNER_ID", cfg.get("owner_id", 0)))
        playlist = load_json(PLAYLIST, [])
        first = playlist[0] if playlist else {}
        default_url = first.get("url", "") if isinstance(first, dict) else first
        self.stream_url = os.environ.get("STREAM_URL", default_url)
        self.title = "إذاعة القرآن الكريم"

        # Deployments without files: restore the session from env.
        # SESSION_STRING (short, from export_session_string) is preferred;
        # SESSION_B64 (base64 of voicebot.session) is the fallback.
        session_string = os.environ.get("SESSION_STRING", "")
        session_b64 = os.environ.get("SESSION_B64", "")
        if session_b64 and not os.path.exists(SESSION):
            with open(SESSION, "wb") as f:
                f.write(base64.b64decode(session_b64))
            log.info("session restored from SESSION_B64")

        if session_string:
            self.app = Client("voicebot", api_id=self.api_id,
                              api_hash=self.api_hash, workdir=WORKDIR,
                              session_string=session_string,
                              proxy=egress_proxy())
            log.info("using SESSION_STRING from env")
        else:
            self.app = Client("voicebot", api_id=self.api_id,
                              api_hash=self.api_hash, workdir=WORKDIR,
                              proxy=egress_proxy())
        self.proc = None          # ffmpeg subprocess
        self.want_playing = True
        self.rtmp_url = None
        self.rtmp_key = None
        self.started_at = None

        @self.app.on_message(filters.private & filters.user(self.owner_id))
        async def _commands(_, msg):
            await self.handle_command(msg)

    # ---- call management (MTProto, TCP only) ----
    async def active_call(self):
        try:
            full = await self.app.invoke(GetFullChannel(
                channel=await self.app.resolve_peer(self.chat_id)))
            return getattr(full.full_chat, "call", None)
        except Exception as e:
            log.warning("GetFullChannel failed: %s", e)
            return None

    async def ensure_call(self):
        """Make sure the channel has a live stream; create it if needed."""
        call = await self.active_call()
        if call:
            return call
        log.info("no active call, creating an RTMP live stream on the channel")
        try:
            peer = await self.app.resolve_peer(self.chat_id)
            await self.app.invoke(CreateGroupCall(
                peer=peer, random_id=random.randint(0, 2**31 - 1),
                rtmp_stream=True, title=self.title))
            await asyncio.sleep(3)
            return await self.active_call()
        except Exception as e:
            log.error("CreateGroupCall failed: %s", e)
            return None

    async def discard_call(self):
        call = await self.active_call()
        if not call:
            return
        try:
            await self.app.invoke(DiscardGroupCall(call=call))
            log.info("live call discarded")
        except Exception as e:
            log.warning("DiscardGroupCall failed: %s", e)

    async def fetch_rtmp(self):
        """Return (url, key) for the channel's live stream, or (None, None)."""
        call = await self.ensure_call()
        if not call:
            return None, None
        # NOTE: peer here is the channel (InputPeer), NOT the group call.
        peer = await self.app.resolve_peer(self.chat_id)
        try:
            r = await self.app.invoke(
                GetGroupCallStreamRtmpUrl(peer=peer, revoke=False))
            return r.url, r.key
        except Exception as e:
            log.warning("GetGroupCallStreamRtmpUrl failed (%s); "
                        "recreating the call as RTMP", e)
            await self.discard_call()
            call = await self.ensure_call()
            if not call:
                return None, None
            try:
                r = await self.app.invoke(
                    GetGroupCallStreamRtmpUrl(peer=peer, revoke=False))
                return r.url, r.key
            except Exception as e2:
                log.error("RTMP URL still unavailable: %s", e2)
                return None, None

    # ---- ffmpeg push ----
    def ffmpeg_cmd(self, rtmp_url, key):
        dest = rtmp_url.rstrip("/") + "/" + key
        return ["ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin",
                "-reconnect", "1", "-reconnect_streamed", "1",
                "-reconnect_delay_max", "5",
                "-i", self.stream_url,
                "-vn", "-c:a", "aac", "-b:a", "128k", "-ar", "44100",
                "-f", "flv", dest]

    async def start_push(self):
        """(Re)start ffmpeg pushing the radio to the channel's RTMP."""
        if not self.stream_url:
            log.error("no stream URL configured")
            return False
        url, key = await self.fetch_rtmp()
        if not url or not key:
            log.error("no RTMP endpoint, will retry")
            return False
        self.rtmp_url, self.rtmp_key = url, key
        self.stop_push()
        cmd = self.ffmpeg_cmd(url, key)
        log.info("starting ffmpeg -> %s (key hidden)", url)
        self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.PIPE, text=True)
        import time
        self.started_at = time.time()
        return True

    def stop_push(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.proc = None

    async def supervisor(self):
        """Keep the stream alive: restart ffmpeg (and the call) if it died."""
        while True:
            await asyncio.sleep(10)
            if not self.want_playing:
                continue
            dead = self.proc is None or self.proc.poll() is not None
            if dead:
                if self.proc is not None:
                    err = ""
                    try:
                        _, err = self.proc.communicate(timeout=2)
                    except Exception:
                        pass
                    if err:
                        log.warning("ffmpeg stderr tail: %s", err.strip()[-500:])
                log.info("ffmpeg not running, (re)starting push")
                ok = await self.start_push()
                if not ok:
                    await asyncio.sleep(20)

    # ---- owner commands ----
    async def handle_command(self, msg):
        text = (msg.text or "").strip()
        parts = text.split(None, 1)
        cmd = parts[0].lower() if parts else ""
        arg = parts[1].strip() if len(parts) > 1 else ""

        if cmd == "/play" and arg:
            self.stream_url = arg
            save_json(PLAYLIST, [{"title": arg, "url": arg}])
            self.want_playing = True
            await self.start_push()
            await msg.reply("▶️ بشغّل ده دلوقتي في المكالمة.")
        elif cmd == "/stop":
            self.want_playing = False
            self.stop_push()
            await self.discard_call()
            await msg.reply("⏸️ وقفت البث وقفلت المكالمة.")
        elif cmd == "/start":
            self.want_playing = True
            await self.start_push()
            await msg.reply("▶️ رجعت البث.")
        elif cmd == "/status":
            state = "شغال" if (self.proc and self.proc.poll() is None) else "واقف"
            await msg.reply(f"🎧 {state}: {self.stream_url or 'مفيش رابط'}")
        else:
            await msg.reply(
                "أوامر البوت:\n"
                "/play رابط — شغّل ده دلوقتي\n"
                "/stop — وقف البث واقفل المكالمة\n"
                "/start — ارجع شغّل\n"
                "/status — إيه اللي شغال")

    async def run(self):
        await self.app.start()
        me = await self.app.get_me()
        log.info("logged in as @%s (%s)", me.username, me.id)
        asyncio.create_task(self.supervisor())
        await self.start_push()
        log.info("rtmp streamer running, chat_id=%s stream=%s",
                 self.chat_id, self.stream_url)
        await idle()
        self.stop_push()
        await self.app.stop()


def serve_health(port):
    """Tiny HTTP server so the host (and an uptime monitor) sees us alive."""
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write("OK - Quran radio RTMP streamer is running".encode())

        def log_message(self, *a):
            pass

    HTTPServer(("0.0.0.0", port), H).serve_forever()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))
    threading.Thread(target=serve_health, args=(port,), daemon=True).start()
    log.info("health server on port %s", port)
    asyncio.run(Streamer().run())
