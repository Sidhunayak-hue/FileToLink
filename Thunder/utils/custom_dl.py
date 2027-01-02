"""Stream Telegram file ranges without buffering whole files.

The retry loop is manual rather than with_flood_retry() because a retry resumes at a chunk
offset and every attempt shares one FloodBudget across the fetches it triggers.
"""

import asyncio
import os
import time
from collections import OrderedDict, deque
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import Any

from pyrogram import Client, raw
from pyrogram.errors import (
    FileReferenceEmpty,
    FileReferenceExpired,
    FileReferenceInvalid,
    FloodPremiumWait,
    FloodWait,
    RPCError,
)
from pyrogram.file_id import FileId, FileType
from pyrogram.types import Message

from Thunder.server.exceptions import FileNotFound, StreamRetryable, StreamThrottled
from Thunder.utils.file_properties import (
    extension_from_media_name,
    fetch_message,
    get_media,
    get_uniqid,
    optional_mime_from_media,
)
from Thunder.utils.flood_wait import (
    FLOOD_WAIT_ERRORS,
    FloodBudget,
    flood_wait_seconds,
    sleep_flood_wait,
)
from Thunder.utils.logger import logger
from Thunder.vars import Var

# Must match the 1 MiB chunk stream_media() reads; stream_routes slices with it.
CHUNK_SIZE = 1024 * 1024

def _positive_env_int(name: str, default: int, maximum: int) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        logger.warning("%s must be an integer; using %s", name, default)
        return default
    return max(1, min(value, maximum))


STREAM_MAX_ACTIVE_FETCHES = _positive_env_int("STREAM_MAX_ACTIVE_FETCHES", 8, 64)
STREAM_PREFETCH = min(
    _positive_env_int("STREAM_PREFETCH", 2, 8),
    STREAM_MAX_ACTIVE_FETCHES,
)


class DirectFetchUnsupported(Exception):
    """The direct MTProto path cannot serve this media; use stream_media()."""


def _file_location(file_id: FileId):
    if file_id.file_type == FileType.PHOTO:
        return raw.types.InputPhotoFileLocation(
            id=file_id.media_id,
            access_hash=file_id.access_hash,
            file_reference=file_id.file_reference,
            thumb_size=file_id.thumbnail_size,
        )
    if file_id.file_type in (FileType.CHAT_PHOTO, FileType.THUMBNAIL):
        raise DirectFetchUnsupported("unsupported photo location")
    return raw.types.InputDocumentFileLocation(
        id=file_id.media_id,
        access_hash=file_id.access_hash,
        file_reference=file_id.file_reference,
        thumb_size=file_id.thumbnail_size,
    )

MAX_FILE_REF_RETRIES = 2
STREAM_CHUNK_IDLE_TIMEOUT_SECONDS = 45
MAX_STREAM_STALL_RETRIES = 2
MESSAGE_CACHE_TTL_SECONDS = 30
MESSAGE_CACHE_MAX_ITEMS = 2048
MESSAGE_CACHE_GENERATIONS_MAX_ITEMS = MESSAGE_CACHE_MAX_ITEMS * 4
FILE_REFERENCE_ERRORS = (FileReferenceExpired, FileReferenceEmpty, FileReferenceInvalid)
RETRYABLE_STREAM_ERRORS = (OSError, RPCError)


def _advance_window(chunk_offset: int, chunk_limit: int, yielded_chunks: int) -> tuple[int, int, bool]:
    """Advance chunk cursor; returns (offset, limit, done) when a bounded range finishes."""
    done = False
    if yielded_chunks:
        chunk_offset += yielded_chunks
        if chunk_limit > 0:
            chunk_limit = max(chunk_limit - yielded_chunks, 0)
            done = chunk_limit == 0
    return chunk_offset, chunk_limit, done


async def _wait_for_flood(e: FloodWait | FloodPremiumWait, budget: FloodBudget, context: str) -> None:
    """Sleep out `e` after charging it to `budget`; raise StreamThrottled when the budget is spent."""
    wait = flood_wait_seconds(e)
    if not budget.claim(wait):
        raise StreamThrottled(wait) from e
    logger.debug(f"{type(e).__name__}: {context}, sleep {wait}s")
    await sleep_flood_wait(e, seconds=wait)


class ByteStreamer:
    __slots__ = (
        'chat_id',
        'client',
        '_message_cache',
        '_cache_generations',
        '_eviction_seq',
        '_evicted_floor',
        '_active_fetches',
        '_getfile_semaphore',
    )

    def __init__(self, client: Client) -> None:
        self.client = client
        self.chat_id = int(Var.BIN_CHANNEL)
        self._message_cache: OrderedDict[int, tuple[float, Message]] = OrderedDict()
        self._cache_generations: OrderedDict[int, int] = OrderedDict()
        self._eviction_seq = 0
        self._evicted_floor = 0
        self._active_fetches: dict[int, int] = {}
        # Shared by every HTTP stream using this Telegram client.
        self._getfile_semaphore = asyncio.Semaphore(STREAM_MAX_ACTIVE_FETCHES)

    def _message_generation(self, message_id: int) -> int:
        return self._cache_generations.get(message_id, self._evicted_floor)

    def _evict_message(self, message_id: int | None) -> None:
        if message_id is None:
            return
        had_cache = message_id in self._message_cache
        self._message_cache.pop(message_id, None)
        if had_cache or message_id in self._active_fetches:
            self._eviction_seq += 1
            self._cache_generations[message_id] = self._eviction_seq
            self._cache_generations.move_to_end(message_id)
            while len(self._cache_generations) > MESSAGE_CACHE_GENERATIONS_MAX_ITEMS:
                _, evicted_seq = self._cache_generations.popitem(last=False)
                self._evicted_floor = max(self._evicted_floor, evicted_seq)

    def _cached_message(self, message_id: int) -> Message | None:
        entry = self._message_cache.get(message_id)
        if entry is None:
            return None
        expires_at, message = entry
        if time.monotonic() >= expires_at:
            self._message_cache.pop(message_id, None)
            return None
        self._message_cache.move_to_end(message_id)
        return message

    def _remember_message(self, message_id: int, message: Message) -> None:
        self._message_cache[message_id] = (
            time.monotonic() + MESSAGE_CACHE_TTL_SECONDS,
            message,
        )
        self._message_cache.move_to_end(message_id)
        while len(self._message_cache) > MESSAGE_CACHE_MAX_ITEMS:
            self._message_cache.popitem(last=False)

    async def get_message(self, message_id: int, budget: FloodBudget | None = None) -> Message:
        cached = self._cached_message(message_id)
        if cached is not None:
            return cached

        budget = budget or FloodBudget()
        self._active_fetches[message_id] = self._active_fetches.get(message_id, 0) + 1
        generation = self._message_generation(message_id)
        try:
            while True:
                try:
                    message = await fetch_message(self.client, self.chat_id, message_id)
                    break
                except FLOOD_WAIT_ERRORS as e:
                    await _wait_for_flood(e, budget, "get_message")
                except RETRYABLE_STREAM_ERRORS as e:
                    self._evict_message(message_id)
                    raise StreamRetryable(
                        2, f"Telegram did not answer ({type(e).__name__})"
                    ) from e
                except Exception as e:
                    self._evict_message(message_id)
                    logger.debug(f"Error fetching message {message_id}: {e}", exc_info=True)
                    raise FileNotFound(f"Message {message_id} not found") from e

            if not message or not message.media:
                self._evict_message(message_id)
                raise FileNotFound(f"Message {message_id} not found")
            if generation == self._message_generation(message_id):
                self._remember_message(message_id, message)
            return message
        finally:
            remaining = self._active_fetches.get(message_id, 1) - 1
            if remaining <= 0:
                self._active_fetches.pop(message_id, None)
            else:
                self._active_fetches[message_id] = remaining

    async def _get_file_chunk(self, session, location, offset: int) -> bytes:
        async with self._getfile_semaphore:
            result = await session.invoke(
                raw.functions.upload.GetFile(
                    location=location,
                    offset=offset,
                    limit=CHUNK_SIZE,
                ),
                sleep_threshold=0,
            )
        if isinstance(result, raw.types.upload.File):
            return result.bytes
        # CDN redirects and other response variants are handled by stream_media().
        raise DirectFetchUnsupported(type(result).__name__)

    async def _direct_chunks(
        self,
        target: Message,
        chunk_offset: int,
        chunk_limit: int,
    ) -> AsyncGenerator[bytes]:
        media = get_media(target)
        if media is None or not getattr(media, "file_id", None):
            raise DirectFetchUnsupported("media has no Telegram file_id")

        file_id = FileId.decode(media.file_id)
        location = _file_location(file_id)
        get_session = getattr(self.client, "get_session", None)
        if get_session is None:
            raise DirectFetchUnsupported("client has no media-session API")

        session = await get_session(file_id.dc_id, is_media=True)
        file_size = int(getattr(media, "file_size", 0) or 0)
        last_chunk = (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE if file_size else None
        stop = chunk_offset + chunk_limit if chunk_limit else last_chunk
        if stop is not None and last_chunk is not None:
            stop = min(stop, last_chunk)

        pending: deque[asyncio.Task[bytes]] = deque()
        next_chunk = chunk_offset

        def fill_queue() -> None:
            nonlocal next_chunk
            while len(pending) < STREAM_PREFETCH and (stop is None or next_chunk < stop):
                pending.append(asyncio.create_task(
                    self._get_file_chunk(session, location, next_chunk * CHUNK_SIZE)
                ))
                next_chunk += 1

        try:
            fill_queue()
            while pending:
                # Keep the task in the deque until it completes so cancellation
                # while awaiting it is also handled by the finally block.
                task = pending[0]
                data = await task
                pending.popleft()
                if not data:
                    return
                yield data
                if len(data) < CHUNK_SIZE:
                    return
                fill_queue()
        finally:
            for task in pending:
                if not task.done():
                    task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

    async def _media_chunks(
        self,
        target: Message,
        chunk_offset: int,
        chunk_limit: int,
    ) -> AsyncGenerator[bytes]:
        direct_started = False
        try:
            async with aclosing(
                self._direct_chunks(target, chunk_offset, chunk_limit)
            ) as direct:
                async for chunk in direct:
                    direct_started = True
                    yield chunk
            return
        except DirectFetchUnsupported as error:
            if direct_started:
                # Never splice bytes from two independent transfer implementations.
                raise
            logger.debug("Direct GetFile unavailable; using stream_media(): %s", error)

        async with aclosing(
            self.client.stream_media(target, offset=chunk_offset, limit=chunk_limit)
        ) as stream:
            async for chunk in stream:
                yield chunk

    async def stream_file(
        self,
        media_ref: int | Message,
        offset: int = 0,
        limit: int = 0,
        budget: FloodBudget | None = None,
    ) -> AsyncGenerator[bytes]:
        chunk_offset = offset // CHUNK_SIZE
        chunk_limit = 0
        if limit > 0:
            chunk_limit = ((offset % CHUNK_SIZE) + limit + CHUNK_SIZE - 1) // CHUNK_SIZE

        # One budget for the whole operation, initial fetch included; a caller
        # that resolved the target itself passes the budget it already spent from.
        budget = budget or FloodBudget()
        if isinstance(media_ref, int):
            target = await self.get_message(media_ref, budget)
            raw_id = media_ref
        else:
            target = media_ref
            raw_id = getattr(target, "id", None)
        refresh_id = raw_id if isinstance(raw_id, int) and not isinstance(raw_id, bool) else None
        expected_unique_id = get_uniqid(target)

        last_error: Exception | None = None
        started_stream = False
        file_ref_retries = 0
        stall_retries = 0

        while True:
            yielded_chunks = 0
            try:
                async with aclosing(
                    self._media_chunks(target, chunk_offset, chunk_limit)
                ) as stream:
                    while True:
                        try:
                            chunk = await asyncio.wait_for(
                                anext(stream),
                                timeout=STREAM_CHUNK_IDLE_TIMEOUT_SECONDS,
                            )
                        except StopAsyncIteration:
                            break
                        started_stream = True
                        yielded_chunks += 1
                        yield chunk
                return
            except TimeoutError as e:
                chunk_offset, chunk_limit, done = _advance_window(
                    chunk_offset, chunk_limit, yielded_chunks
                )
                if done:
                    return
                if not started_stream:
                    raise StreamRetryable(
                        2, "Telegram stream stalled before the first chunk"
                    ) from e
                if stall_retries >= MAX_STREAM_STALL_RETRIES:
                    raise StreamRetryable(
                        2, "Telegram stream remained stalled after recovery attempts"
                    ) from e
                stall_retries += 1
                logger.warning(
                    f"Telegram stream stalled; resuming at chunk {chunk_offset} "
                    f"(recovery {stall_retries}/{MAX_STREAM_STALL_RETRIES})"
                )
                # The aclosing context above has closed the stalled iterator. Opening a
                # fresh stream at the next chunk preserves the exact byte sequence.
                continue
            except FLOOD_WAIT_ERRORS as e:
                chunk_offset, chunk_limit, done = _advance_window(
                    chunk_offset, chunk_limit, yielded_chunks
                )
                if done:
                    return
                await _wait_for_flood(e, budget, "stream_file")
            except FILE_REFERENCE_ERRORS as e:
                chunk_offset, chunk_limit, done = _advance_window(
                    chunk_offset, chunk_limit, yielded_chunks
                )
                if done:
                    return
                if refresh_id is not None and file_ref_retries < MAX_FILE_REF_RETRIES:
                    file_ref_retries += 1
                    logger.debug(f"{type(e).__name__}: refreshing message {refresh_id}")
                    self._evict_message(refresh_id)
                    refreshed = await self.get_message(refresh_id, budget)
                    if get_uniqid(refreshed) != expected_unique_id:
                        raise FileNotFound(
                            f"Media changed during stream for message {refresh_id}"
                        ) from e
                    target = refreshed
                    continue
                raise StreamRetryable(2, "Telegram file reference kept expiring") from e
            except Exception as e:
                last_error = e
                logger.debug(f"Error streaming media: {e}", exc_info=True)
                if started_stream:
                    raise
                if isinstance(e, RETRYABLE_STREAM_ERRORS):
                    raise StreamRetryable(2, f"Telegram did not answer ({type(e).__name__})") from e
                break

        raise FileNotFound(f"Unable to stream file: {last_error}") from last_error

    async def read_range(
        self, message: Message, offset: int, length: int, *, max_bytes: int = 1024 * 1024
    ) -> bytes:
        """Read one strictly bounded arbitrary file range via Telegram GetFile."""
        if offset < 0 or length < 1 or max_bytes < 1:
            raise ValueError("offset must be non-negative and length/max_bytes positive")
        bounded = min(length, max_bytes, 8 * 1024 * 1024)
        aligned_offset = offset - (offset % CHUNK_SIZE)
        skip = offset - aligned_offset
        fetch_limit = min(8 * 1024 * 1024, bounded + skip)
        chunks = []
        remaining = fetch_limit
        async for chunk in self.stream_file(
            message, offset=aligned_offset, limit=fetch_limit
        ):
            piece = chunk[:remaining]
            chunks.append(piece)
            remaining -= len(piece)
            if remaining <= 0:
                break
        return b"".join(chunks)[skip:skip + bounded]

    async def read_prefix(self, message: Message, max_bytes: int = 8 * 1024 * 1024) -> bytes:
        """Read a strictly bounded file prefix using Telegram byte-range streaming."""
        return await self.read_range(message, 0, max_bytes, max_bytes=8 * 1024 * 1024)

    def get_file_info_sync(self, message: Message) -> dict[str, Any]:
        media = get_media(message)
        if not media:
            return {"message_id": message.id, "error": "No media"}

        media_type = type(media).__name__.lower()
        file_name = getattr(media, 'file_name', None) or f"Thunder_{message.id}.{extension_from_media_name(media_type)}"
        mime_type = optional_mime_from_media(media)

        return {
            "message_id": message.id,
            "file_size": getattr(media, 'file_size', 0) or 0,
            "file_name": file_name,
            "mime_type": mime_type,
            "unique_id": getattr(media, 'file_unique_id', None),
            "media_type": media_type
        }
