"""On-demand H.264/AAC HLS compatibility fallback for browsers without HEVC decode."""

import asyncio
import os
import re
import shutil
import time
from pathlib import Path

from aiohttp import web

from Thunder.utils.bot_utils import quote_media_name
from Thunder.utils.canonical_files import get_file_by_hash
from Thunder.utils.logger import logger
from Thunder.vars import Var

routes = web.RouteTableDef()
_HASH_RE = re.compile(r"^[0-9a-f]{20}$")
_SEGMENT_RE = re.compile(r"^segment_\d{5,8}\.ts$")
_CACHE_ROOT = Path(os.getenv("HLS_CACHE_DIR", "/tmp/thunder/hls"))
_MAX_ACTIVE_JOBS = 1
_STARTUP_WAIT_SECONDS = 35
_JOBS: dict[str, dict] = {}
_LOCK = asyncio.Lock()


def build_ffmpeg_command(source_url: str, output_dir: Path) -> list[str]:
    """Build a bounded-CPU, phone-compatible HLS encode command."""
    playlist = output_dir / "master.m3u8"
    segments = output_dir / "segment_%05d.ts"
    return [
        "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "warning", "-y",
        "-i", source_url,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-sn", "-dn",
        # Compatibility rendition is intentionally capped to a modest 480p bitrate
        # to avoid filling a small dyno's ephemeral filesystem on long movies.
        "-vf", "scale='min(854,iw)':-2:flags=fast_bilinear",
        "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
        "-b:v", "650k", "-maxrate", "750k", "-bufsize", "1500k",
        "-pix_fmt", "yuv420p", "-profile:v", "baseline", "-level", "3.0",
        "-force_key_frames", "expr:gte(t,n_forced*4)",
        "-c:a", "aac", "-b:a", "96k", "-ac", "2",
        "-f", "hls", "-hls_time", "4", "-hls_list_size", "0",
        "-hls_playlist_type", "event",
        "-hls_flags", "independent_segments+temp_file",
        "-hls_segment_filename", str(segments), str(playlist),
    ]


async def _ensure_job(secure_hash: str) -> dict:
    if not _HASH_RE.fullmatch(secure_hash):
        raise web.HTTPNotFound(text="HLS rendition not found")

    existing = _JOBS.get(secure_hash)
    if existing:
        existing["last_access"] = time.monotonic()
        return existing

    async with _LOCK:
        existing = _JOBS.get(secure_hash)
        if existing:
            existing["last_access"] = time.monotonic()
            return existing

        active = sum(1 for job in _JOBS.values() if job["process"].returncode is None)
        if active >= _MAX_ACTIVE_JOBS:
            raise web.HTTPServiceUnavailable(
                text="The compatibility converter is busy. Please retry shortly.",
                headers={"Retry-After": "15"},
            )

        # Keep at most one completed rendition on the ephemeral dyno disk.
        # Active jobs are never evicted; a second active conversion is rejected.
        for old_hash, old_job in tuple(_JOBS.items()):
            if old_hash != secure_hash and old_job["process"].returncode is not None:
                shutil.rmtree(old_job["directory"], ignore_errors=True)
                _JOBS.pop(old_hash, None)

        record = await get_file_by_hash(secure_hash, raise_on_error=False)
        if not record:
            raise web.HTTPNotFound(text="Media file not found")

        file_name = record.get("file_name") or f"file_{secure_hash}.mkv"
        source_url = (
            f"{Var.URL.rstrip('/')}/f/{secure_hash}/"
            f"{quote_media_name(file_name)}?disposition=inline"
        )
        output_dir = _CACHE_ROOT / secure_hash
        output_dir.mkdir(parents=True, exist_ok=True)
        # Remove partial output left by an interrupted previous process.
        for old_file in output_dir.glob("*"):
            if old_file.is_file():
                old_file.unlink(missing_ok=True)

        command = build_ffmpeg_command(source_url, output_dir)
        try:
            process = await asyncio.create_subprocess_exec(
                *command,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
        except FileNotFoundError as error:
            raise web.HTTPServiceUnavailable(
                text="HLS compatibility encoder is not installed on this server."
            ) from error

        job = {
            "process": process,
            "directory": output_dir,
            "last_access": time.monotonic(),
            "started_at": time.monotonic(),
        }
        _JOBS[secure_hash] = job
        logger.info("Started on-demand H.264/AAC HLS fallback for %s", secure_hash)
        return job


async def _wait_for_playlist(job: dict) -> Path:
    playlist = job["directory"] / "master.m3u8"
    deadline = time.monotonic() + _STARTUP_WAIT_SECONDS
    while time.monotonic() < deadline:
        if playlist.is_file() and playlist.stat().st_size > 0:
            return playlist
        process = job["process"]
        if process.returncode is not None:
            raise web.HTTPBadGateway(
                text="The compatibility encoder stopped before producing an HLS playlist."
            )
        await asyncio.sleep(0.25)
    raise web.HTTPServiceUnavailable(
        text="The compatibility rendition is still being prepared. Retry in a few seconds.",
        headers={"Retry-After": "5"},
    )


@routes.get("/hls/{secure_hash:[0-9a-f]{20}}/master.m3u8")
async def hls_playlist(request: web.Request):
    job = await _ensure_job(request.match_info["secure_hash"])
    playlist = await _wait_for_playlist(job)
    return web.FileResponse(
        playlist,
        headers={
            "Content-Type": "application/vnd.apple.mpegurl",
            "Cache-Control": "no-store, no-cache, must-revalidate",
            "Access-Control-Allow-Origin": "*",
        },
    )


@routes.get("/hls/{secure_hash:[0-9a-f]{20}}/{segment}")
async def hls_segment(request: web.Request):
    segment = request.match_info["segment"]
    if not _SEGMENT_RE.fullmatch(segment):
        raise web.HTTPNotFound(text="HLS segment not found")
    job = await _ensure_job(request.match_info["secure_hash"])
    path = job["directory"] / segment
    if not path.is_file():
        raise web.HTTPNotFound(text="HLS segment is not ready yet")
    return web.FileResponse(
        path,
        headers={
            "Content-Type": "video/mp2t",
            "Cache-Control": "public, max-age=31536000, immutable",
            "Access-Control-Allow-Origin": "*",
        },
    )


async def cleanup_hls_jobs(_app: web.Application) -> None:
    """Stop active encoders before the web process exits."""
    for job in tuple(_JOBS.values()):
        process = job["process"]
        if process.returncode is None:
            process.terminate()
            try:
                await asyncio.wait_for(process.wait(), timeout=3)
            except TimeoutError:
                process.kill()
                await process.wait()
        shutil.rmtree(job["directory"], ignore_errors=True)
    _JOBS.clear()
