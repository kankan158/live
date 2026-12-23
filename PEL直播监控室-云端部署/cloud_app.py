import http.client
import json
import logging
import os
from base64 import b64decode
from binascii import Error
from hmac import compare_digest
from urllib.parse import parse_qs

from waitress import serve

from streamlink.exceptions import StreamlinkError

from serve import PAGE, ROOT, ROOM_INFO, ROOM_INFO_LOCK, SLOTS, open_stream, resolve_room, store_room_info

HEADERS = [
    ("Cache-Control", "no-store"),
    ("X-Content-Type-Options", "nosniff"),
    ("X-Frame-Options", "DENY"),
    ("Referrer-Policy", "no-referrer"),
]


def reply(start, status, content_type, body, extra=()):
    start(status, HEADERS + [
        ("Content-Type", content_type),
        ("Content-Length", str(len(body))),
        *extra,
    ])
    return [body]


def json_reply(start, status, body, extra=()):
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    return reply(start, status, "application/json; charset=utf-8", data, extra)


def authorized(header, password):
    scheme, separator, value = header.partition(" ")
    if scheme.lower() != "basic" or not separator or len(value) > 1024:
        return False
    try:
        credentials = b64decode(value, validate=True)
    except (Error, ValueError):
        return False
    return compare_digest(credentials, b"pel:" + password)


def relay(start, source, quality):
    if not SLOTS.acquire(blocking=False):
        yield from json_reply(start, "429 Too Many Requests", {"error": "已达到并发直播路数上限"})
        return
    media = None
    try:
        try:
            url = resolve_room(source)
            key = (source, quality)
            media = open_stream(url, quality, lambda info: store_room_info(key, info))
            first = media.read(4096)
            if first.startswith(b"FLV"):
                kind = "video/x-flv"
            elif len(first) > 192 and first[0] == 0x47 and first[188] == 0x47:
                kind = "video/mp2t"
            else:
                raise ValueError("房间没有返回可播放的直播流")
        except ValueError as error:
            yield from json_reply(start, "404 Not Found", {"error": str(error)})
            return
        except (StreamlinkError, OSError, http.client.HTTPException):
            yield from json_reply(start, "502 Bad Gateway", {"error": "云端暂时无法从平台获取直播"})
            return

        start("200 OK", HEADERS + [("Content-Type", kind), ("X-Accel-Buffering", "no")])
        yield first
        try:
            while chunk := media.read(64 * 1024):
                yield chunk
        except (StreamlinkError, OSError):
            return
    finally:
        try:
            if media is not None:
                media.close()
        finally:
            SLOTS.release()


def app(environ, start):
    path = environ.get("PATH_INFO")
    if environ.get("REQUEST_METHOD") != "GET":
        return json_reply(start, "405 Method Not Allowed", {"error": "仅支持 GET"}, [("Allow", "GET")])
    if path == "/healthz":
        return json_reply(start, "200 OK", {"status": "ok"})

    password = os.environ.get("MONITOR_PASSWORD", "").encode("utf-8")
    if not password:
        return json_reply(start, "503 Service Unavailable", {"error": "请在服务环境变量中设置 MONITOR_PASSWORD"})
    if not authorized(environ.get("HTTP_AUTHORIZATION", ""), password):
        return json_reply(start, "401 Unauthorized", {"error": "请输入监控室用户名和密码"}, [
            ("WWW-Authenticate", 'Basic realm="PEL Live Wall", charset="UTF-8"'),
        ])
    if environ.get("HTTP_SEC_FETCH_SITE") == "cross-site" and path.startswith("/api/"):
        return json_reply(start, "403 Forbidden", {"error": "只接受监控室页面发出的播放请求"})

    if path == "/":
        return reply(start, "200 OK", "text/html; charset=utf-8", PAGE.read_bytes())
    if path == "/mpegts.js":
        return reply(start, "200 OK", "text/javascript; charset=utf-8", (ROOT / "mpegts.js").read_bytes())
    if path not in ("/api/live", "/api/live/info"):
        return json_reply(start, "404 Not Found", {"error": "地址不存在"})

    try:
        query = parse_qs(environ.get("QUERY_STRING", ""), max_num_fields=8)
    except ValueError:
        return json_reply(start, "400 Bad Request", {"error": "直播请求参数格式不正确"})
    source = query.get("room", [""])[0]
    quality = query.get("quality", [""])[0]
    if not source or len(source) > 2048 or len(quality) > 32:
        return json_reply(start, "400 Bad Request", {"error": "请粘贴有效的直播间地址"})
    if path == "/api/live/info":
        with ROOM_INFO_LOCK:
            info = ROOM_INFO.get((source, quality), {})
        return json_reply(start, "200 OK", info)
    return relay(start, source, quality)


if __name__ == "__main__":
    logging.getLogger("streamlink").setLevel(logging.CRITICAL)
    serve(
        app,
        host=os.environ.get("BIND_HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "10000")),
        threads=20,
        connection_limit=64,
        max_request_header_size=16384,
        max_request_body_size=1024,
        outbuf_high_watermark=262144,
    )
