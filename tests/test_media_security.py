"""Media response headers prevent active MIME and filename injection."""

from Thunder.server.stream_routes import (
    _normalize_mime_type,
    _response_content_type,
    build_content_disposition,
    resolve_media_disposition,
)


def test_inline_is_limited_to_passive_media_types():
    assert resolve_media_disposition({"disposition": "inline"}, "video/mp4") == "inline"
    assert resolve_media_disposition({"disposition": "inline"}, "audio/ogg") == "inline"
    assert resolve_media_disposition({"disposition": "inline"}, "image/jpeg") == "inline"
    assert resolve_media_disposition({"disposition": "inline"}, "text/html") == "attachment"
    assert resolve_media_disposition({"disposition": "inline"}, "image/svg+xml") == "attachment"
    assert resolve_media_disposition({"disposition": "inline"}, None) == "attachment"
    assert resolve_media_disposition({"disposition": "attachment"}, "video/mp4") == "attachment"


def test_mime_normalization_and_header_validation():
    assert _normalize_mime_type(" VIDEO/MP4 ; codecs=avc1") == "video/mp4"
    assert _response_content_type("video/mp4; codecs=avc1", "video/mp4") == "video/mp4; codecs=avc1"
    assert _response_content_type("video/mp4\r\nX-Evil: yes", "video/mp4") == "video/mp4"
    assert _response_content_type("text/html", "video/mp4") == "video/mp4"


def test_content_disposition_has_safe_ascii_and_utf8_filenames():
    header = build_content_disposition("attachment", "../ఫైల్\r\nX-Evil: yes.mkv")
    assert header.startswith('attachment; filename=".._')
    assert "filename*=UTF-8''" in header
    assert "\r" not in header
    assert "\n" not in header
    assert "/" not in header
    assert "X-Evil" in header  # the text remains harmless filename content, not a new header
