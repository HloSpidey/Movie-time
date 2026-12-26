import asyncio
import os
from aiohttp import web
from telethon import TelegramClient

API_ID = int(os.environ.get("TG_API_ID", "37974396"))
API_HASH = os.environ.get("TG_API_HASH", "8b78a21ea348ae8b1da56aad4f799ab2")
BOT_TOKEN = os.environ.get("TG_BOT_TOKEN", "7710297763:AAHxtTBDZoFxvzwZtI2u0IfqLql1n2qwuJ4")
CHAT = os.environ.get("TG_CHAT", "MovieTime1921").lstrip("@")
MSG_ID = int(os.environ.get("TG_MSG_ID", "11"))
CHUNK_SIZE = 512 * 1024

client = TelegramClient("bot_session", API_ID, API_HASH)
media_cache = {}


async def get_media():
    if "media" not in media_cache:
        msg = await client.get_messages(CHAT, ids=MSG_ID)
        if not msg or not msg.media or not msg.file:
            raise web.HTTPNotFound(text="Video message not found")
        media_cache["media"] = msg.media
        media_cache["size"] = msg.file.size
    return media_cache["media"], media_cache["size"]


def cors_headers():
    return {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
        "Access-Control-Allow-Headers": "Range",
        "Accept-Ranges": "bytes",
    }


async def handle_options(request):
    return web.Response(status=204, headers=cors_headers())


async def handle_health(request):
    return web.Response(text="ok")


async def handle_stream(request):
    media, size = await get_media()
    range_hdr = request.headers.get("Range")

    if range_hdr and range_hdr.startswith("bytes="):
        start_s, _, end_s = range_hdr[6:].partition("-")
        try:
            start = int(start_s) if start_s else 0
            end = int(end_s) if end_s else size - 1
        except ValueError:
            return web.Response(status=400, text="Invalid Range")

        if start < 0 or start >= size:
            return web.Response(
                status=416,
                headers={**cors_headers(), "Content-Range": f"bytes */{size}"},
            )

        end = max(start, min(end, size - 1))
        status = 206
    else:
        start, end = 0, size - 1
        status = 200

    length = end - start + 1
    headers = {
        **cors_headers(),
        "Content-Type": "video/mp4",
        "Content-Length": str(length),
    }
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"

    if request.method == "HEAD":
        return web.Response(status=status, headers=headers)

    resp = web.StreamResponse(status=status, headers=headers)
    await resp.prepare(request)

    aligned_offset = (start // 4096) * 4096
    skip = start - aligned_offset
    remaining = length

    try:
        async for chunk in client.iter_download(
            media, offset=aligned_offset, request_size=CHUNK_SIZE
        ):
            if skip > 0:
                chunk = chunk[skip:]
                skip = 0
            if not chunk:
                continue
            if len(chunk) > remaining:
                chunk = chunk[:remaining]
            await resp.write(chunk)
            remaining -= len(chunk)
            if remaining <= 0:
                break
    except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
        pass

    return resp


async def on_startup(app):
    await client.start(bot_token=BOT_TOKEN)


async def on_cleanup(app):
    await client.disconnect()


app = web.Application()
app.on_startup.append(on_startup)
app.on_cleanup.append(on_cleanup)
app.router.add_get("/", handle_health)
app.router.add_route("OPTIONS", "/stream", handle_options)
app.router.add_route("HEAD", "/stream", handle_stream)
app.router.add_get("/stream", handle_stream)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    web.run_app(app, host="0.0.0.0", port=port)
