import http.client
import json
import logging
import re
import sys
import webbrowser
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore, Lock, Thread
from urllib.parse import parse_qs, urljoin, urlsplit

from streamlink import Streamlink
from streamlink.exceptions import StreamlinkError

ROOT = Path(__file__).resolve().parent
PAGE = ROOT / "index.html"
HOST = "127.0.0.1"
PORT = 8765
SLOTS = BoundedSemaphore(12)
ROOM_INFO = OrderedDict()
ROOM_INFO_LOCK = Lock()
ROOMS = {
    "live.douyin.com": r"/[A-Za-z0-9_-]{1,64}/?",
    "www.huya.com": r"/[\w-]{1,64}/?",
    "m.huya.com": r"/[\w-]{1,64}/?",
    "www.douyu.com": r"/\d{1,16}/?",
    "m.douyu.com": r"/\d{1,16}/?",
}


def clean_room(value):
    url = urlsplit(value)
    if url.scheme != "https" or url.netloc not in ROOMS:
        raise ValueError("不支持这个直播平台")
    if not re.fullmatch(ROOMS[url.netloc], url.path, flags=re.ASCII):
        raise ValueError("请粘贴直播间地址")
    canonical = {
        "m.huya.com": "www.huya.com",
        "m.douyu.com": "www.douyu.com",
    }.get(url.hostname, url.hostname)
    return f"https://{canonical}{url.path}"


def resolve_room(value):
    url = urlsplit(value)
    if url.scheme == "https" and url.netloc == "v.douyin.com":
        if not re.fullmatch(r"/[A-Za-z0-9_-]{2,40}/?", url.path):
            raise ValueError("无法识别此抖音分享短链")
        conn = http.client.HTTPSConnection("v.douyin.com", timeout=8)
        try:
            conn.request("GET", url.path)
            resp = conn.getresponse()
            target = resp.getheader("Location")
            if resp.status not in (301, 302, 303, 307, 308) or not target:
                raise ValueError("短链未返回直播间，请粘贴网页版直播间地址")
            value = urljoin(value, target)
        finally:
            conn.close()
    return clean_room(value)


def open_stream(url, quality="", on_info=None):
    session = Streamlink({
        "http-timeout": 10.0,
        "stream-timeout": 15.0,
    })
    _, plugin_class, resolved_url = session.resolve_url(url, follow_redirect=False)
    plugin = plugin_class(session, resolved_url)
    streams = plugin.streams()
    qualities = [
        name for name in streams
        if name not in ("best", "worst", "ao", "audio", "audio_only")
        and re.fullmatch(r"[\w+.-]{1,32}", name, flags=re.ASCII)
    ]
    selected = quality if quality in qualities else "sd1" if "sd1" in qualities else next(iter(qualities), "")
    stream = streams.get(selected)
    if stream is None:
        raise ValueError("直播未开播或平台暂未提供公开播放流")
    if on_info:
        on_info({
            "author": str(plugin.get_author() or "").strip()[:100],
            "room": urlsplit(url).path.strip("/"),
            "url": url,
            "qualities": qualities,
            "selected": selected,
        })
    return stream.open()


def store_room_info(key, info):
    with ROOM_INFO_LOCK:
        ROOM_INFO[key] = info
        ROOM_INFO.move_to_end(key)
        if len(ROOM_INFO) > 128:
            ROOM_INFO.popitem(last=False)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Avoid logging share links and media URLs.
        pass

    def send_bytes(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_problem(self, status, detail):
        self.send_bytes(status, "application/json; charset=utf-8",
                        json.dumps({"error": detail}, ensure_ascii=False).encode("utf-8"))

    def do_GET(self):
        if self.headers.get("Host") != f"{HOST}:{PORT}":
            self.send_problem(403, "请从本机地址打开监控室")
            return
        if self.headers.get("Sec-Fetch-Site") == "cross-site":
            self.send_problem(403, "只接受监控室页面发出的请求")
            return
        request = urlsplit(self.path)
        if request.path == "/":
            self.send_bytes(200, "text/html; charset=utf-8", PAGE.read_bytes())
        elif request.path == "/mpegts.js":
            self.send_bytes(200, "text/javascript; charset=utf-8", (ROOT / "mpegts.js").read_bytes())
        elif request.path in ("/api/live", "/api/live/info"):
            query = parse_qs(request.query)
            source = query.get("room", [""])[0]
            quality = query.get("quality", [""])[0]
            if request.path == "/api/live":
                self.relay(source, quality)
            else:
                with ROOM_INFO_LOCK:
                    info = ROOM_INFO.get((source, quality), {})
                body = json.dumps(info, ensure_ascii=False).encode("utf-8")
                self.send_bytes(200, "application/json; charset=utf-8", body)
        else:
            self.send_problem(404, "地址不存在")

    def relay(self, source, quality):
        if not SLOTS.acquire(blocking=False):
            self.send_problem(429, "已达到本机的并发直播路数上限")
            return
        media = None
        started = False
        try:
            url = resolve_room(source)
            media = open_stream(url, quality, lambda info: store_room_info((source, quality), info))
            # Send headers once upstream media has arrived. Otherwise return a clear error.
            first = media.read(4096)
            if not first:
                raise ValueError("没有收到直播数据")
            if first.startswith(b"FLV"):
                kind = "video/x-flv"
            elif len(first) > 192 and first[0] == 0x47 and first[188] == 0x47:
                kind = "video/mp2t"
            else:
                raise ValueError("此房间返回了当前播放器不支持的流格式")
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            started = True
            self.wfile.write(first)
            while chunk := media.read(64 * 1024):
                self.wfile.write(chunk)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except ValueError as error:
            if not started:
                self.send_problem(404, str(error))
        except (StreamlinkError, OSError, http.client.HTTPException):
            if not started:
                self.send_problem(502, "暂时无法从平台获取直播，请确认房间已开播后刷新")
        finally:
            try:
                if media is not None:
                    media.close()
            finally:
                SLOTS.release()

    def setup(self):
        self.request.settimeout(25)
        super().setup()


if __name__ == "__main__":
    logging.getLogger("streamlink").setLevel(logging.CRITICAL)
    print(f"PEL 直播监控室  http://{HOST}:{PORT}/", flush=True)
    with ThreadingHTTPServer((HOST, PORT), Handler) as server:
        if "--open" in sys.argv:
            Thread(target=webbrowser.open, args=(f"http://{HOST}:{PORT}/",), daemon=True).start()
        server.serve_forever()
