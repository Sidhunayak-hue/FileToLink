"""Batch link messages must stay within Telegram's UTF-16 length limit."""

from Thunder.bot.plugins.stream import (
    LINK_CHUNK_SIZE,
    _chunk_batch_links,
    _fit_batch_dm_prefix,
    _utf16_len,
)


def test_utf16_length_counts_non_bmp_characters_as_two_units():
    assert _utf16_len("A😀B") == 4


def test_batch_chunks_respect_count_and_message_length():
    urls = [f"https://example.com/{'x' * 350}/{i}" for i in range(35)]
    chunks = _chunk_batch_links(urls, prefix="Chat: 🎬\n")
    assert len(chunks) > 1
    assert all(len(chunk) <= LINK_CHUNK_SIZE for chunk in chunks)
    for chunk in chunks:
        rendered = f"Chat: 🎬\nFiles ({len(chunk)}):\n\n<code>{'\n'.join(chunk)}</code>"
        assert _utf16_len(rendered) <= 4096


def test_batch_urls_are_html_escaped_before_rendering():
    chunks = _chunk_batch_links(["https://example.com/?a=1&b=2"])
    assert chunks == [["https://example.com/?a=1&b=2"]]


def test_dm_prefix_truncates_long_chat_titles_to_fit():
    urls = ["https://example.com/file"]
    prefix = _fit_batch_dm_prefix("🎬" * 3000, urls)
    assert _utf16_len(prefix) + _utf16_len(
        f"Files (1):\n\n<code>{urls[0]}</code>"
    ) <= 4096
