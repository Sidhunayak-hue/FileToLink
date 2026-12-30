"""Batch link messages must stay within Telegram's UTF-16 length limit."""

from Thunder.bot.plugins.stream import (
    LINK_CHUNK_SIZE,
    _chunk_batch_links,
    _fit_batch_dm_prefix,
    _render_batch_link_chunk,
    _utf16_len,
)


def test_utf16_length_counts_non_bmp_characters_as_two_units():
    assert _utf16_len("A😀B") == 4


def test_batch_chunks_respect_count_and_message_length():
    urls = [f"https://example.com/{'x' * 350}/{i}" for i in range(35)]
    prefix = "Chat: 🎬\n"
    chunks = _chunk_batch_links(urls, prefix=prefix)
    assert len(chunks) > 1
    assert all(len(chunk) <= LINK_CHUNK_SIZE for chunk in chunks)
    for chunk in chunks:
        rendered = prefix + _render_batch_link_chunk(chunk)
        assert _utf16_len(rendered) <= 4096


def test_batch_link_chunk_escapes_html_entities():
    rendered = _render_batch_link_chunk(["https://example.com/?a=1&b=2"])
    assert "&amp;" in rendered
    assert "<code>" in rendered


def test_dm_prefix_truncates_long_chat_titles_to_fit():
    urls = ["https://example.com/file"]
    prefix = _fit_batch_dm_prefix("🎬" * 3000, urls)
    assert _utf16_len(prefix + _render_batch_link_chunk(urls)) <= 4096
