"""HTTP downloads, Range streaming, and player pages."""
import asyncio
import gzip
import hashlib
import hmac
import os
import re
import secrets
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import NamedTuple, cast
from urllib.parse import quote, unquote

from aiohttp import ClientConnectionError, web
from pyrogram.types import Message

from Thunder import StartTime, __version__
from Thunder.bot import StreamBot, multi_clients, work_loads
from Thunder.server.exceptions import FileNotFound, InvalidHash, StreamRetryable, StreamThrottled
from Thunder.utils.bot_utils import gen_canonical_links, quote_media_name
from Thunder.utils.canonical_files import (
    PUBLIC_HASH_LENGTH,
    get_file_by_hash,
    get_or_create_canonical_file,
)
from Thunder.utils.custom_dl import CHUNK_SIZE, RETRYABLE_STREAM_ERRORS, ByteStreamer
from Thunder.utils.file_properties import fetch_message, get_media
from Thunder.utils.flood_wait import FloodBudget
from Thunder.utils.logger import logger
from Thunder.utils.render_template import render_media_page, render_page
from Thunder.utils.time_format import get_readable_time
from Thunder.vars import Var

routes = web.RouteTableDef()
@routes.post("/api/v1/stream-link")
async def integration_stream_link(request: web.Request):
    # Check API key
    api_key = Var.INTEGRATION_API_KEY

    if not api_key:
        raise web.HTTPServiceUnavailable(
            text="Integration API is not configured"
        )

    supplied_key = request.headers.get("X-API-Key", "")

    if not hmac.compare_digest(supplied_key, api_key):
        raise web.HTTPUnauthorized(text="Invalid API key")

    # Read request
    try:
        data = await request.json()
        source_chat_id = int(data["source_chat_id"])
        source_message_id = int(data["source_message_id"])
    except (ValueError, TypeError, KeyError):
        raise web.HTTPBadRequest(
            text="source_chat_id and source_message_id are required"
        ) from None

    # Fetch original message using Thunder's Telegram bot
    try:
        source_message = await fetch_message(StreamBot, source_chat_id, source_message_id)

        if (
            not source_message
            or getattr(source_message, "empty", False)
            or not get_media(source_message)
        ):
            raise web.HTTPNotFound(text="Media message not found")

        # Copy into Thunder's BIN_CHANNEL only if not already stored
        async def copy_to_bin(message):
            return await message.copy(chat_id=Var.BIN_CHANNEL)

        record, stored_message, reused = await get_or_create_canonical_file(
            source_message,
            copy_to_bin
        )

        if not record:
            raise web.HTTPInternalServerError(
                text="Could not create streaming file"
            )

        # Generate the existing canonical browser-player URL
        links = await gen_canonical_links(
            file_name=record["file_name"],
            file_size=record["file_size"],
            public_hash=record["public_hash"],
            shortener=False
        )

        return web.json_response({
            "success": True,
            "stream_link": links["stream_link"],
            "file_name": links["media_name"],
            "file_size": links["media_size"],
            "reused": reused
        })

    except web.HTTPException:
        raise

    except Exception as e:
        logger.error(
            f"Integration stream-link error: {e}",
            exc_info=True
        )
        raise web.HTTPInternalServerError(
            text="Unable to generate streaming link"
        ) from e

SECURE_HASH_LENGTH = 6


def _stream_limit_from_env(name: str, default: int) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        logger.warning("%s must be an integer; using %s", name, default)
        return default
    return max(1, value)


# Per-client HTTP viewer cap; ByteStreamer independently caps active GetFile RPCs.
MAX_CONCURRENT_PER_CLIENT = _stream_limit_from_env("MAX_CONCURRENT_STREAMS_PER_CLIENT", 8)
OVERLOAD_RETRY_AFTER_SECONDS = 2
RANGE_SPEC_REGEX = re.compile(r"^(?P<start>[0-9]*)-(?P<end>[0-9]*)$")
PATTERN_HASH_FIRST = re.compile(
    rf"^([a-zA-Z0-9_-]{{{SECURE_HASH_LENGTH}}})(\d+)(?:/.*)?$")
VALID_HASH_REGEX = re.compile(r'^[a-zA-Z0-9_-]+$')
VALID_PUBLIC_HASH_REGEX = re.compile(rf'^[0-9a-f]{{{PUBLIC_HASH_LENGTH}}}$')
VALID_DISPOSITIONS = {"inline", "attachment"}
_SAFE_INLINE_MEDIA_TYPE_RE = re.compile(r"^(?:video|audio|image)/[a-z0-9.+-]+$")
_DISPOSITION_BLOCKED_CHARS = {*range(0x20), 0x7F, *range(0x80, 0xA0), *range(0x202A, 0x202F), *range(0x2066, 0x206A)}
INLINE_MEDIA_CSP = "sandbox"

CORS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
    "Access-Control-Allow-Headers": "Range, Content-Type, If-None-Match, If-Range",
    "Access-Control-Expose-Headers": "Content-Length, Content-Range, Content-Disposition, ETag, Accept-Ranges",
}

streamers = {}
CLIENT_REST_SECONDS = 60
MAX_CLIENT_FAILOVER_ATTEMPTS = 3
AFFINITY_LOAD_SLACK = 1
MAX_AFFINITY_ENTRIES = 4096
STREAM_CLIENT_STALL_TIMEOUT_SECONDS = 15
MAX_MIDSTREAM_RECOVERIES = 2
client_rest_until: dict[int, float] = {}
_file_affinity: OrderedDict[int, int] = OrderedDict()


def forget_client(client_id: int) -> None:
    """Drop cached stream and affinity state when a Telegram client leaves the pool."""
    streamers.pop(client_id, None)
    client_rest_until.pop(client_id, None)
    for message_id in [key for key, value in _file_affinity.items() if value == client_id]:
        del _file_affinity[message_id]


def _remember_affinity(message_id: int, client_id: int) -> None:
    _file_affinity[message_id] = client_id
    _file_affinity.move_to_end(message_id)
    while len(_file_affinity) > MAX_AFFINITY_ENTRIES:
        _file_affinity.popitem(last=False)


def reset_selection_state() -> None:
    """Reset transient stream selection and affinity state between lifecycle generations."""
    streamers.clear()
    client_rest_until.clear()
    _file_affinity.clear()


HEADERS_SENT_KEY = web.RequestKey("thunder_media_headers_sent", bool)


def get_streamer(client_id: int) -> ByteStreamer:
    client = multi_clients[client_id]
    streamer = streamers.get(client_id)
    if streamer is None or streamer.client is not client:
        streamer = ByteStreamer(client)
        streamers[client_id] = streamer
    return streamer


def parse_media_request(path: str) -> tuple[int, str]:
    clean_path = unquote(path).strip('/')

    match = PATTERN_HASH_FIRST.match(clean_path)
    if match:
        try:
            message_id = int(match.group(2))
            secure_hash = match.group(1)
            if (len(secure_hash) == SECURE_HASH_LENGTH and
                    VALID_HASH_REGEX.match(secure_hash)):
                return message_id, secure_hash
        except ValueError as e:
            raise InvalidHash(f"Invalid message ID format in path: {e}") from e

    raise InvalidHash("Invalid URL structure or missing hash")


def validate_public_hash(public_hash: str) -> str:
    secure_hash = public_hash.strip().lower()
    if len(secure_hash) != PUBLIC_HASH_LENGTH or not VALID_PUBLIC_HASH_REGEX.match(secure_hash):
        raise InvalidHash("Invalid canonical file hash")
    return secure_hash


def select_optimal_client(
    excluded: set[int] | None = None, *, affinity_key: int | None = None
) -> tuple[int, ByteStreamer]:
    excluded = excluded or set()
    total_cap = Var.MAX_CONCURRENT_STREAMS_TOTAL
    if total_cap > 0 and sum(work_loads.values()) >= total_cap:
        raise web.HTTPTooManyRequests(
            text=f"Server is handling the maximum of {total_cap} concurrent streams. Please retry shortly.",
            headers={**CORS_HEADERS, "Retry-After": str(OVERLOAD_RETRY_AFTER_SECONDS)},
        )
    now = time.monotonic()
    available_clients = [
        (cid, load) for cid, load in work_loads.items()
        if cid not in excluded
        and load < MAX_CONCURRENT_PER_CLIENT
        and client_rest_until.get(cid, 0.0) <= now
    ]

    if not available_clients:
        candidates = [
            (cid, load) for cid, load in work_loads.items()
            if cid not in excluded and load < MAX_CONCURRENT_PER_CLIENT
        ]
        if candidates:
            retry_after = max(
                1,
                round(min(client_rest_until.get(cid, now) for cid, _load in candidates) - now),
            )
            raise web.HTTPServiceUnavailable(
                text="Telegram clients are temporarily recovering. Please retry shortly.",
                headers={**CORS_HEADERS, "Retry-After": str(retry_after)},
            )
        if not work_loads:
            message = "No available clients to handle the request. Please try again later."
        else:
            loads = list(work_loads.values())
            load_range = f"~{min(loads)}–{max(loads)}" if min(loads) != max(loads) else f"~{min(loads)}"
            message = (
                "All Telegram clients are currently at capacity "
                f"({load_range} active streams). Please retry shortly."
            )
        raise web.HTTPServiceUnavailable(
            text=message,
            headers={**CORS_HEADERS, "Retry-After": str(OVERLOAD_RETRY_AFTER_SECONDS)},
        )

    best_client_id, best_load = min(available_clients, key=lambda item: (item[1], item[0]))
    assert isinstance(best_client_id, int)
    client_id = cast(int, best_client_id)
    if affinity_key is not None:
        sticky_id = _file_affinity.get(affinity_key)
        if sticky_id is not None:
            sticky_load = next((load for cid, load in available_clients if cid == sticky_id), None)
            if sticky_load is not None and sticky_load <= best_load + AFFINITY_LOAD_SLACK:
                client_id = sticky_id
        _remember_affinity(affinity_key, client_id)
    return client_id, get_streamer(client_id)


def get_content_disposition(query: Mapping[str, str]) -> str:
    disposition = query.get("disposition", "attachment").strip().lower()
    return disposition if disposition in VALID_DISPOSITIONS else "attachment"


class RangeSelection(NamedTuple):
    """Resolved byte range; partial is true only when a Range was honored."""

    start: int
    end: int
    partial: bool


def _unsatisfiable_range(file_size: int) -> web.HTTPRequestRangeNotSatisfiable:
    return web.HTTPRequestRangeNotSatisfiable(
        headers={**CORS_HEADERS, "Content-Range": f"bytes */{file_size}"}
    )


def parse_range_header(range_header: str, file_size: int) -> RangeSelection:
    """Resolve Range; clamp ends and ignore unknown units, multi-ranges and huge numbers."""
    full = RangeSelection(0, file_size - 1, False)
    if not range_header:
        return full

    unit, separator, spec = range_header.partition("=")
    if not separator or unit.strip().lower() != "bytes":
        return full

    if "," in spec:
        members = [part.strip() for part in spec.split(",") if part.strip()]
        if not members:
            raise web.HTTPBadRequest(
                text=f"Invalid range header: {range_header}",
                headers={**CORS_HEADERS, "X-Content-Type-Options": "nosniff"},
            )
        for member in members:
            match = RANGE_SPEC_REGEX.fullmatch(member)
            if not match or not any(match.groups()):
                raise web.HTTPBadRequest(
                    text=f"Invalid range header: {range_header}",
                    headers={**CORS_HEADERS, "X-Content-Type-Options": "nosniff"},
                )
        return full

    match = RANGE_SPEC_REGEX.fullmatch(spec.strip())
    if not match or not any(match.groups()):
        raise web.HTTPBadRequest(
            text=f"Invalid range header: {range_header}",
            headers={**CORS_HEADERS, "X-Content-Type-Options": "nosniff"},
        )

    start_str = match.group("start")
    end_str = match.group("end")

    if start_str:
        try:
            start = int(start_str)
            end = min(int(end_str), file_size - 1) if end_str else file_size - 1
        except ValueError:
            return full
        if start >= file_size or start > end:
            raise _unsatisfiable_range(file_size)
        return RangeSelection(start, end, True)

    try:
        suffix_len = int(end_str)
    except ValueError:
        return full
    if suffix_len <= 0:
        raise _unsatisfiable_range(file_size)
    return RangeSelection(max(file_size - suffix_len, 0), file_size - 1, True)


def _retryable(e: StreamRetryable, text: str) -> web.HTTPServiceUnavailable:
    return web.HTTPServiceUnavailable(
        text=text,
        headers={**CORS_HEADERS, "Retry-After": str(max(1, round(e.retry_after)))},
    )


def _resolve_unique_id(file_info: dict) -> str:
    unique_id = file_info.get("unique_id") or file_info.get("file_unique_id")
    if not unique_id:
        raise FileNotFound("File unique ID not found in info.")
    return unique_id


def _resolve_filename(file_info: dict, mime_type: str) -> str:
    filename = file_info.get("file_name")
    if filename:
        return filename

    ext = mime_type.split('/')[-1] if '/' in mime_type else 'bin'
    ext_map = {'jpeg': 'jpg', 'mpeg': 'mp3', 'octet-stream': 'bin'}
    ext = ext_map.get(ext, ext)
    return f"file_{secrets.token_hex(4)}.{ext}"


def _normalize_mime_type(mime_type: object) -> str:
    if not isinstance(mime_type, str):
        return "application/octet-stream"
    return mime_type.split(";", 1)[0].strip(" \t").lower() or "application/octet-stream"


def _is_safe_inline_mime(mime_type: str) -> bool:
    return bool(_SAFE_INLINE_MEDIA_TYPE_RE.fullmatch(mime_type) and not mime_type.endswith("+xml"))


def resolve_media_disposition(query: Mapping[str, str], mime_type: object) -> str:
    if get_content_disposition(query) != "inline":
        return "attachment"
    return "inline" if _is_safe_inline_mime(_normalize_mime_type(mime_type)) else "attachment"


def build_content_disposition(disposition: str, filename: str) -> str:
    clean = "".join(ch for ch in filename if ord(ch) not in _DISPOSITION_BLOCKED_CHARS)
    clean = clean.replace(chr(92), "_").replace("/", "_") or "file"
    ascii_name = clean.encode("ascii", "replace").decode("ascii").replace(chr(34), chr(39)).strip() or "file"
    return f"{disposition}; filename=\"{ascii_name}\"; filename*=UTF-8''{quote(clean, safe='')}"


def _response_content_type(raw_mime: object, normalized_mime: str) -> str:
    if isinstance(raw_mime, str):
        cleaned = raw_mime.strip()
        safe_header = cleaned and not any(
            ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cleaned
        )
        matching_mime = cleaned.split(";", 1)[0].strip().lower() == normalized_mime
        if safe_header and matching_mime:
            return cleaned
    return normalized_mime


def _media_etag(file_info: dict, disposition: str) -> str:
    """Build a stable validator from the Telegram file identity and representation."""
    unique_id = _resolve_unique_id(file_info)
    value = hashlib.sha256(f"{unique_id}:{disposition}".encode()).hexdigest()
    return f'"{value}"'


def _if_none_match_matches(request: web.Request, etag: str) -> bool:
    """Match If-None-Match using weak comparison, including wildcard and tag lists."""
    for header in request.headers.getall("If-None-Match", ()):
        value = header.strip()
        if value == "*":
            return True
        # Split only on commas outside quoted entity tags.
        for candidate in re.findall(r'(?:W/)?"[^"\\]*"|[^,]+', value):
            candidate = candidate.strip()
            if candidate.startswith("W/"):
                candidate = candidate[2:].strip()
            if candidate == etag:
                return True
    return False


class _ClientLease:
    """Own one request's stream slot and move it when a Telegram client fails."""

    def __init__(self, affinity_key: int | None = None) -> None:
        self.affinity_key = affinity_key
        self.tried: set[int] = set()
        self.client_id: int | None = None
        self.streamer: ByteStreamer | None = None
        self._active = False
        self._take()

    @property
    def current_streamer(self) -> ByteStreamer:
        assert self.streamer is not None
        return self.streamer

    def _take(self) -> None:
        client_id, streamer = select_optimal_client(
            excluded=self.tried, affinity_key=self.affinity_key
        )
        self.client_id = client_id
        self.client = multi_clients.get(client_id)
        self.streamer = streamer
        self.tried.add(client_id)
        work_loads[client_id] += 1
        self._active = True

    def switch(self) -> bool:
        """Rest this client and acquire a different healthy client slot."""
        if self.client_id is not None:
            client_rest_until[self.client_id] = time.monotonic() + CLIENT_REST_SECONDS
        self.release()
        try:
            self._take()
        except web.HTTPServiceUnavailable:
            return False
        return True

    def progressed(self) -> None:
        """A delivered chunk proves this client works; allow it to be retried later."""
        if self.client_id is not None:
            self.tried = {self.client_id}

    def release(self) -> None:
        if (
            self._active
            and self.client_id is not None
            and self.client_id in work_loads
            and multi_clients.get(self.client_id) is self.client
        ):
            work_loads[self.client_id] = max(0, work_loads[self.client_id] - 1)
        self._active = False


async def _close_stream_safely(stream) -> None:
    try:
        await stream.aclose()
    except Exception as e:
        logger.debug(f"Media stream close failed: {type(e).__name__}")


async def _serve_media_response(
    request: web.Request,
    *,
    file_info: dict,
    streamer: ByteStreamer,
    lease: _ClientLease,
    media_ref: int | Message,
    unique_id: str,
    budget: FloodBudget | None = None,
):
    file_size = int(file_info.get('file_size', 0) or 0)
    if file_size <= 0:
        raise FileNotFound("File size is reported as zero or unavailable.")

    budget = budget or FloodBudget()
    media_id = media_ref if isinstance(media_ref, int) else media_ref.id
    raw_mime_type = file_info.get("mime_type")
    mime_type = _normalize_mime_type(raw_mime_type)
    content_type = _response_content_type(raw_mime_type, mime_type)
    filename = _resolve_filename(file_info, mime_type)
    disposition = resolve_media_disposition(request.query, raw_mime_type)
    etag = _media_etag(file_info, disposition)

    # Conditional validation takes precedence over Range (RFC 9110).
    if _if_none_match_matches(request, etag):
        return web.Response(
            status=304,
            headers={
                "ETag": etag,
                "Cache-Control": "public, max-age=31536000",
                **CORS_HEADERS,
            },
        )

    # Range applies to GET only. HEAD always describes the full representation.
    range_header = "" if request.method == "HEAD" else request.headers.get("Range", "")
    if range_header:
        if_range_values = request.headers.getall("If-Range", ())
        if len(if_range_values) > 1 or (
            if_range_values and if_range_values[0].strip() != etag
        ):
            range_header = ""
    selection = parse_range_header(range_header, file_size)
    start, end = selection.start, selection.end
    content_length = end - start + 1

    headers = {
        "Content-Type": content_type,
        "Content-Length": str(content_length),
        "Content-Disposition": build_content_disposition(disposition, filename),
        "Accept-Ranges": "bytes",
        "ETag": etag,
        "Cache-Control": "public, max-age=31536000",
        "Connection": "keep-alive",
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Headers": "Range, Content-Type, *",
        "Access-Control-Expose-Headers": (
            "Content-Length, Content-Range, Content-Disposition"),
        "X-Content-Type-Options": "nosniff"
    }
    if disposition == "inline":
        headers["Content-Security-Policy"] = INLINE_MEDIA_CSP

    if selection.partial:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

    response = web.StreamResponse(
        status=206 if selection.partial else 200,
        headers=headers,
    )

    if request.method == 'HEAD':
        await response.prepare(request)
        request[HEADERS_SENT_KEY] = True
        await response.write_eof()
        return response

    bytes_sent = 0
    bytes_to_skip = start % CHUNK_SIZE
    stream = streamer.stream_file(
        media_ref,
        offset=start,
        limit=content_length,
        budget=budget,
    )
    streams_to_close = [stream]

    midstream_recoveries = 0
    try:
        while bytes_sent < content_length:
            try:
                # ByteStreamer owns the chunk idle timeout and bounded retry/resume
                # loop. A shorter route-level timeout cancels its iterator before
                # that recovery logic can run.
                chunk = await anext(stream)
            except StopAsyncIteration:
                break
            except (TimeoutError, StreamThrottled, StreamRetryable, *RETRYABLE_STREAM_ERRORS) as stream_error:
                # Before the first response byte, let _deliver_media retry normally.
                if bytes_sent == 0:
                    if isinstance(stream_error, TimeoutError):
                        raise StreamRetryable(2, "Telegram stream stalled before the first chunk") from stream_error
                    raise
                await _close_stream_safely(stream)
                last_error = stream_error
                for _recovery_attempt in range(midstream_recoveries, MAX_MIDSTREAM_RECOVERIES):
                    try:
                        switched = lease.switch()
                    except web.HTTPException as switch_error:
                        response.force_close()
                        raise last_error from switch_error
                    if not switched:
                        response.force_close()
                        raise last_error from None

                    midstream_recoveries += 1
                    new_streamer = lease.current_streamer
                    try:
                        new_target = await asyncio.wait_for(
                            new_streamer.get_message(media_id, budget),
                            timeout=STREAM_CLIENT_STALL_TIMEOUT_SECONDS,
                        )
                        new_info = new_streamer.get_file_info_sync(new_target)
                        if (
                            _resolve_unique_id(new_info) != unique_id
                            or int(new_info.get("file_size", 0) or 0) != file_size
                        ):
                            raise FileNotFound(
                                f"Media identity changed while resuming message {media_id}"
                            )
                    except (TimeoutError, StreamThrottled, StreamRetryable, *RETRYABLE_STREAM_ERRORS) as retry_error:
                        last_error = (
                            StreamRetryable(2, "Telegram message fetch timed out")
                            if isinstance(retry_error, TimeoutError) else retry_error
                        )
                        continue
                    except Exception:
                        response.force_close()
                        raise

                    streamer = new_streamer
                    stream = streamer.stream_file(
                        new_target,
                        offset=start + bytes_sent,
                        limit=content_length - bytes_sent,
                        budget=budget,
                    )
                    streams_to_close.append(stream)
                    bytes_to_skip = (start + bytes_sent) % CHUNK_SIZE
                    logger.warning(
                        f"Resuming message {media_id} on Telegram client {lease.client_id} "
                        f"after {bytes_sent} bytes"
                    )
                    break
                else:
                    response.force_close()
                    raise last_error
                continue

            if bytes_to_skip > 0:
                if len(chunk) <= bytes_to_skip:
                    bytes_to_skip -= len(chunk)
                    continue
                chunk = chunk[bytes_to_skip:]
                bytes_to_skip = 0

            remaining = content_length - bytes_sent
            if len(chunk) > remaining:
                chunk = chunk[:remaining]

            if chunk:
                if not request.get(HEADERS_SENT_KEY):
                    await response.prepare(request)
                    request[HEADERS_SENT_KEY] = True
                await response.write(chunk)
                bytes_sent += len(chunk)
                lease.progressed()
                budget.reset()

    finally:
        for active_stream in streams_to_close:
            await _close_stream_safely(active_stream)

    if bytes_sent < content_length:
        if not request.get(HEADERS_SENT_KEY):
            raise RuntimeError(
                f"Stream ended before any bytes were sent for media {media_id}"
            )
        logger.warning(
            f"Short transfer: sent {bytes_sent} of {content_length} promised "
            f"bytes for media {media_id}; aborting the connection"
        )
        response.force_close()
        raise ConnectionResetError(
            f"stream ended after {bytes_sent} of {content_length} bytes")

    await response.write_eof()
    return response


# Explicit allowlist so this route cannot become a directory walk: paths are
# built from this table, not the request.
PLAYER_ASSET_DIR = Path(__file__).resolve().parent.parent / "template"
PLAYER_ASSETS = {
    "player.css": ("player.css", "text/css; charset=utf-8"),
    "player.js": ("player.js", "application/javascript; charset=utf-8"),
}
# Safe to cache hard: the page links these with a ?v= content fingerprint.
ASSET_CACHE_CONTROL = "public, max-age=31536000, immutable"
_asset_cache: dict[str, tuple[str, bytes, bytes]] = {}


@routes.get("/assets/{name}", allow_head=True)
async def player_asset(request: web.Request):
    asset = PLAYER_ASSETS.get(request.match_info["name"])
    if asset is None:
        raise web.HTTPNotFound(text="Asset not found")
    file_name, content_type = asset

    path = PLAYER_ASSET_DIR / file_name
    try:
        stat = path.stat()
    except OSError as e:
        logger.error(f"Player asset missing: {file_name} - {e}")
        raise web.HTTPNotFound(text="Asset not found") from e

    # mtime+size is enough to revalidate a build-time asset.
    etag = f'"{stat.st_mtime_ns:x}-{stat.st_size:x}"'
    if etag in request.headers.get("If-None-Match", ""):
        return web.Response(status=304, headers={"ETag": etag, "Cache-Control": ASSET_CACHE_CONTROL})

    # Cache raw/gzipped bytes per ETag; assets are small and bounded.
    cached = _asset_cache.get(file_name)
    if cached is None or cached[0] != etag:
        try:
            raw = path.read_bytes()
        except OSError as e:
            logger.error(f"Player asset missing: {file_name} - {e}")
            raise web.HTTPNotFound(text="Asset not found") from e
        cached = (etag, raw, gzip.compress(raw, 6))
        _asset_cache[file_name] = cached
    _, body, compressed = cached

    common = {
        "Cache-Control": ASSET_CACHE_CONTROL,
        "ETag": etag,
        "X-Content-Type-Options": "nosniff",
        # Gzip is negotiated per response, so the caches must not mix the two.
        "Vary": "Accept-Encoding",
    }
    if "gzip" in request.headers.get("Accept-Encoding", "").lower():
        response = web.Response(
            body=compressed,
            # charset= is passed separately, so the media type must not carry it.
            content_type=content_type.split(";", 1)[0],
            charset="utf-8",
            headers={**common, "Content-Encoding": "gzip"},
        )
    else:
        response = web.Response(
            body=body,
            content_type=content_type.split(";", 1)[0],
            charset="utf-8",
            headers=common,
        )
    return response


@routes.get("/", allow_head=True)
async def root_redirect(request):
    raise web.HTTPFound("https://github.com/fyaz05/FileToLink")


@routes.get("/status", allow_head=True)
async def status_endpoint(request):
    uptime = time.time() - StartTime
    total_load = sum(work_loads.values())
    bot_username = StreamBot.me.username if StreamBot.me else None

    workload_distribution = {str(k): v for k, v in sorted(work_loads.items())}

    # Cached counts only: frequent public probes must not run checks or expose IDs/hosts.
    configuration = request.app.get(CONFIGURATION_STATUS_KEY)

    payload = {
        "server": {
            "status": "operational",
            "version": __version__,
            "uptime": get_readable_time(uptime)
        },
        "telegram_bot": {
            "username": (
                f"@{bot_username}" if bot_username else None
            ),
            "active_clients": len(multi_clients)
        },
        "resources": {
            "total_workload": total_load,
            "workload_distribution": workload_distribution
        }
    }
    if configuration is not None:
        payload["configuration"] = configuration

    return web.json_response(payload, headers={"Access-Control-Allow-Origin": "*"})


CONFIGURATION_STATUS_KEY = web.AppKey("configuration_status", dict)


def configuration_summary(report) -> dict:
    return {
        "startup": bool(report is not None and not report.failures),
        "passed": len(report.passed) if report else 0,
        "warnings": len(report.warnings) if report else 0,
        "failures": len(report.failures) if report else 0,
    }


def refresh_configuration_summary(target: dict, report) -> None:
    """Mutate in place; replacing app state after startup is deprecated."""
    target.clear()
    target.update(configuration_summary(report))


@routes.options("/status")
async def status_options(request: web.Request):
    return web.Response(headers={
        **CORS_HEADERS,
        "Access-Control-Max-Age": "86400"
    })


@routes.options(r"/{path:.+}")
async def media_options(request: web.Request):
    return web.Response(headers={
        **CORS_HEADERS,
        "Access-Control-Max-Age": "86400"
    })


@routes.get(r"/watch/{secure_hash:[0-9a-f]{20}}", allow_head=True)
@routes.get(r"/watch/f/{secure_hash}/{name:.+}", allow_head=True)
async def canonical_media_preview(request: web.Request):
    try:
        secure_hash = validate_public_hash(request.match_info["secure_hash"])
        file_record = await get_file_by_hash(secure_hash, raise_on_error=False)
        if not file_record:
            raise FileNotFound("Canonical file not found")

        file_name = file_record.get("file_name") or f"file_{secure_hash}"
        src = f"{Var.URL.rstrip('/')}/f/{secure_hash}/{quote_media_name(file_name)}"
        rendered_page = await render_media_page(
            file_name,
            f"{src}?disposition=inline",
            mime_type=file_record.get("mime_type") or "application/octet-stream",
            file_size=int(file_record.get("file_size") or 0),
            hls_url=f"{Var.URL.rstrip('/')}/hls/{secure_hash}/master.m3u8",
        )

        response = web.Response(
            text=rendered_page,
            content_type='text/html',
            headers={
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Headers": "Range, Content-Type, *",
                "X-Content-Type-Options": "nosniff",
            }
        )
        response.enable_compression()
        return response
    except (InvalidHash, FileNotFound) as e:
        logger.debug(f"Canonical preview error: {type(e).__name__} - {e}", exc_info=True)
        raise web.HTTPNotFound(text="Resource not found", headers=CORS_HEADERS) from e
    except Exception as e:
        error_id = secrets.token_hex(6)
        logger.error(f"Canonical preview error {error_id}: {e}", exc_info=True)
        raise web.HTTPInternalServerError(
            text=f"Server error occurred: {error_id}", headers=CORS_HEADERS) from e


@routes.get(r"/watch/{path:.+}", allow_head=True)
async def media_preview(request: web.Request):
    try:
        path = request.match_info["path"]
        message_id, secure_hash = parse_media_request(path)

        rendered_page = await render_page(message_id, secure_hash)

        response = web.Response(
            text=rendered_page,
            content_type='text/html',
            headers={
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Headers": "Range, Content-Type, *",
                "X-Content-Type-Options": "nosniff",
            }
        )
        response.enable_compression()
        return response

    except (InvalidHash, FileNotFound) as e:
        logger.debug(
            f"Client error in preview: {type(e).__name__} - {e}",
            exc_info=True)
        raise web.HTTPNotFound(text="Resource not found", headers=CORS_HEADERS) from e
    except Exception as e:
        error_id = secrets.token_hex(6)
        logger.error(f"Preview error {error_id}: {e}", exc_info=True)
        raise web.HTTPInternalServerError(
            text=f"Server error occurred: {error_id}", headers=CORS_HEADERS) from e


async def _deliver_media(
    request: web.Request,
    label: str,
    serve: Callable[[_ClientLease], Awaitable[web.StreamResponse]],
    *,
    affinity_key: int | None = None,
) -> web.StreamResponse:
    lease = _ClientLease(affinity_key)
    last_retryable: StreamRetryable | None = None
    max_attempts = min(MAX_CLIENT_FAILOVER_ATTEMPTS, len(work_loads))

    try:
        for attempt in range(max_attempts):
            try:
                return await serve(lease)
            except (StreamThrottled, StreamRetryable) as e:
                if request.get(HEADERS_SENT_KEY):
                    logger.debug(
                        f"{label} stream failed after headers sent on client {lease.client_id}: {e}"
                    )
                    raise
                last_retryable = e
                logger.warning(
                    f"{label} stream setup failed on Telegram client {lease.client_id}; "
                    f"trying another client ({attempt + 1}/{max_attempts}): {e}"
                )
                if attempt + 1 >= max_attempts or not lease.switch():
                    break
            except (InvalidHash, FileNotFound) as e:
                if request.get(HEADERS_SENT_KEY):
                    logger.debug(
                        f"{label} stream raised {type(e).__name__} after headers sent: {e}"
                    )
                    raise
                logger.debug(f"{label} client error: {type(e).__name__} - {e}", exc_info=True)
                raise web.HTTPNotFound(text="Resource not found", headers=CORS_HEADERS) from e
            except ClientConnectionError as e:
                # A viewer can close the socket while response headers are being sent.
                # This is not a Telegram failure and must not trigger client failover.
                logger.debug(f"{label} viewer disconnected before response: {type(e).__name__}")
                return web.Response(status=499)
            except web.HTTPException:
                if request.get(HEADERS_SENT_KEY):
                    raise
                raise
            except Exception as e:
                if request.get(HEADERS_SENT_KEY):
                    logger.debug(
                        f"{label} stream failed after headers sent: {type(e).__name__} - {e}"
                    )
                    raise
                error_id = secrets.token_hex(6)
                logger.error(f"{label} stream error {error_id}: {e}", exc_info=True)
                raise web.HTTPInternalServerError(
                    text=f"Server error during streaming: {error_id}",
                    headers=CORS_HEADERS) from e

        if last_retryable is not None:
            if isinstance(last_retryable, StreamThrottled):
                message = "Telegram is throttling this file; retry shortly."
            else:
                message = "Telegram could not prepare this file; retry shortly."
            raise _retryable(last_retryable, message) from last_retryable

        raise web.HTTPServiceUnavailable(
            text="No healthy Telegram clients are currently available. Please retry shortly.",
            headers={**CORS_HEADERS, "Retry-After": str(OVERLOAD_RETRY_AFTER_SECONDS)},
        )
    finally:
        lease.release()


@routes.get("/api/v1/media-info/{secure_hash:[0-9a-f]{20}}")
async def canonical_media_info(request: web.Request):
    """Return codec IDs using at most 18 MiB of bounded Telegram byte ranges."""
    from Thunder.utils.media_probe import locate_tracks_seek_position, probe_matroska

    prefix_limit = 8 * 1024 * 1024
    fallback_limit = 16 * 1024 * 1024
    tracks_limit = 1024 * 1024
    total_probe_limit = 18 * 1024 * 1024

    try:
        secure_hash = validate_public_hash(request.match_info["secure_hash"])
        record = await get_file_by_hash(secure_hash, raise_on_error=False)
        if not record:
            raise FileNotFound("Canonical file not found")
        media_id = int(record["canonical_message_id"])
        lease = _ClientLease(media_id)
        try:
            streamer = lease.current_streamer
            target = await streamer.get_message(media_id, FloodBudget())
            prefix = await streamer.read_prefix(target, max_bytes=prefix_limit)
            total_read = len(prefix)
            seek_offset = locate_tracks_seek_position(prefix)
            fallback_reason = None

            if seek_offset is None and len(prefix) == prefix_limit:
                # SeekHead may itself be beyond the initial prefix. Extend the
                # contiguous scan once, keeping the aggregate budget explicit.
                extra = await streamer.read_range(
                    target, prefix_limit, fallback_limit - prefix_limit,
                    max_bytes=fallback_limit - prefix_limit,
                )
                prefix += extra
                total_read += len(extra)
                seek_offset = locate_tracks_seek_position(prefix)
                if seek_offset is None:
                    fallback_reason = (
                        "SeekHead/Tracks location not found within the 16 MiB "
                        "bounded prefix; file may omit SeekHead or place it later"
                    )

            tracks_data = None
            if seek_offset is not None:
                if seek_offset < 0 or seek_offset >= int(record.get("file_size") or 0):
                    fallback_reason = "SeekHead Tracks offset is outside the reported file size"
                    seek_offset = None
                else:
                    tracks_data = await streamer.read_range(
                        target, seek_offset, tracks_limit, max_bytes=tracks_limit
                    )
                    # Telegram GetFile returns aligned 1 MiB chunks. A non-aligned
                    # SeekPosition can therefore consume up to one extra chunk.
                    aligned = seek_offset - (seek_offset % (1024 * 1024))
                    fetched = min(
                        int(record.get("file_size") or 0) - aligned,
                        ((seek_offset - aligned + tracks_limit + (1024 * 1024) - 1)
                         // (1024 * 1024)) * (1024 * 1024),
                    )
                    total_read += fetched

            result = probe_matroska(
                prefix, max_bytes=total_probe_limit, tracks_data=tracks_data,
                total_probe_bytes=total_read, seek_offset=seek_offset,
                fallback_reason=fallback_reason,
            )
            result.update({
                "file_name": record.get("file_name"),
                "file_size": int(record.get("file_size") or 0),
                "telegram_message_id": media_id,
                "diagnostic_scope": "container and track codec IDs only; no frame decoding",
            })
            return web.json_response(result, headers=CORS_HEADERS)
        finally:
            lease.release()
    except (InvalidHash, FileNotFound) as error:
        raise web.HTTPNotFound(text="Resource not found", headers=CORS_HEADERS) from error
    except (StreamRetryable, StreamThrottled) as error:
        raise _retryable(error, "Telegram could not read the bounded media probe.") from error
    except Exception as error:
        error_id = secrets.token_hex(6)
        logger.error(f"Media info probe failed {error_id}: {error}", exc_info=True)
        raise web.HTTPInternalServerError(
            text=f"Media info probe failed: {error_id}", headers=CORS_HEADERS
        ) from error


@routes.get(r"/download/{secure_hash:[0-9a-f]{20}}", allow_head=True)
@routes.get(r"/f/{secure_hash}/{name:.+}", allow_head=True)
async def canonical_media_delivery(request: web.Request):
    try:
        secure_hash = validate_public_hash(request.match_info["secure_hash"])
        file_record = await get_file_by_hash(secure_hash, raise_on_error=False)
        if not file_record:
            raise FileNotFound("Canonical file not found")
        _resolve_unique_id(file_record)
        media_ref = int(file_record["canonical_message_id"])
    except (InvalidHash, FileNotFound) as e:
        logger.debug(f"Canonical client error: {type(e).__name__} - {e}", exc_info=True)
        raise web.HTTPNotFound(text="Resource not found", headers=CORS_HEADERS) from e
    except Exception as e:
        error_id = secrets.token_hex(6)
        logger.error(f"Canonical server error {error_id}: {e}", exc_info=True)
        raise web.HTTPInternalServerError(
            text=f"An unexpected server error occurred: {error_id}",
            headers=CORS_HEADERS) from e

    record = file_record
    return await _deliver_media(
        request,
        "canonical",
        lambda lease: _serve_media_response(
            request,
            file_info=record,
            streamer=lease.current_streamer,
            lease=lease,
            media_ref=media_ref,
            unique_id=_resolve_unique_id(record),
        ),
        affinity_key=media_ref,
    )


@routes.get(r"/{path:.+}", allow_head=True)
async def media_delivery(request: web.Request):
    async def serve(lease: _ClientLease) -> web.StreamResponse:
        streamer = lease.current_streamer
        budget = FloodBudget()
        try:
            target = await asyncio.wait_for(
                streamer.get_message(message_id, budget),
                timeout=STREAM_CLIENT_STALL_TIMEOUT_SECONDS,
            )
        except TimeoutError as e:
            raise StreamRetryable(2, "Telegram message fetch timed out") from e
        file_info = streamer.get_file_info_sync(target)
        unique_id = _resolve_unique_id(file_info)

        if unique_id[:SECURE_HASH_LENGTH] != secure_hash:
            raise InvalidHash("Provided hash does not match file's unique ID.")
        return await _serve_media_response(
            request,
            file_info=file_info,
            streamer=streamer,
            lease=lease,
            media_ref=target,
            unique_id=unique_id,
            budget=budget,
        )

    try:
        message_id, secure_hash = parse_media_request(request.match_info["path"])
    except InvalidHash as e:
        logger.debug(f"Client error: {type(e).__name__} - {e}", exc_info=True)
        raise web.HTTPNotFound(text="Resource not found", headers=CORS_HEADERS) from e

    return await _deliver_media(request, "media", serve, affinity_key=message_id)
