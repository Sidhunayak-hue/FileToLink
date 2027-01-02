"""Pure command-builder checks for the opt-in HLS compatibility pipeline."""

from pathlib import Path

from Thunder.server.hls_fallback import build_ffmpeg_command


def test_hls_fallback_transcodes_to_phone_compatible_h264_aac():
    command = build_ffmpeg_command(
        "https://example.invalid/source.mkv?disposition=inline",
        Path("/tmp/hls-test"),
    )

    assert command[0] == "ffmpeg"
    assert "-c:v" in command
    assert command[command.index("-c:v") + 1] == "libx264"
    assert "-c:a" in command
    assert command[command.index("-c:a") + 1] == "aac"
    assert "yuv420p" in command
    assert "-f" in command
    assert command[command.index("-f") + 1] == "hls"
    assert "master.m3u8" in command[-1]
    assert "segment_%05d.ts" in command[command.index("-hls_segment_filename") + 1]
    assert "ultrafast" in command
