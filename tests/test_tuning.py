"""Token-aware stream and Telegram read-ahead defaults."""

from Thunder.utils import tuning


def test_auto_capacity_defaults_scale_with_token_count():
    assert tuning.auto_stream_cap(1) == 16
    assert tuning.auto_stream_cap(20) == 20
    assert tuning.auto_read_ahead(1) == 64
    assert tuning.auto_read_ahead(5) == 80


def test_configured_token_count_counts_only_nonempty_token_slots(monkeypatch):
    monkeypatch.setattr(
        tuning, "clean_bot_token",
        lambda raw, default: (raw.strip() if raw and raw.strip() else default, False),
    )
    monkeypatch.setenv("BOT_TOKEN", "primary")
    monkeypatch.setenv("MULTI_TOKEN1", "")
    monkeypatch.setenv("MULTI_TOKEN2", "secondary")
    monkeypatch.setenv("MULTI_TOKEN3", " ")
    assert tuning.configured_token_count() == 2


def test_read_ahead_auto_value_is_applied_before_client_creation(monkeypatch):
    monkeypatch.setattr(
        tuning, "clean_bot_token",
        lambda raw, default: (raw if raw else default, False),
    )
    monkeypatch.setenv("BOT_TOKEN", "primary")
    monkeypatch.setenv("MULTI_TOKEN2", "secondary")
    monkeypatch.delenv("WZGRAM_MAX_READ_AHEAD", raising=False)
    monkeypatch.setattr(tuning, "_AUTO_READ_AHEAD", None)
    tuning.apply_auto_read_ahead()
    assert __import__("os").environ["WZGRAM_MAX_READ_AHEAD"] == "64"

def test_auto_integer_accepts_quoted_override(monkeypatch):
    monkeypatch.setenv("MAX_CONCURRENT_STREAMS_TOTAL", '"24"')
    assert tuning.auto_env_int("MAX_CONCURRENT_STREAMS_TOTAL", 16, minimum=0) == 24


def test_auto_integer_rejects_invalid_and_below_minimum_values(monkeypatch):
    from Thunder.utils import config_values

    monkeypatch.setattr(config_values, "PROBLEMS", [])
    monkeypatch.setenv("MAX_CONCURRENT_STREAMS_TOTAL", "not-a-number")
    assert tuning.auto_env_int("MAX_CONCURRENT_STREAMS_TOTAL", 16, minimum=0) == 16
    monkeypatch.setenv("MAX_CONCURRENT_STREAMS_TOTAL", "-1")
    assert tuning.auto_env_int("MAX_CONCURRENT_STREAMS_TOTAL", 16, minimum=0) == 16
    assert len(config_values.PROBLEMS) == 2

def test_wzgram_tuning_runs_before_pyrogram_import():
    from pathlib import Path

    source = (Path(__file__).resolve().parents[1] / "Thunder" / "__main__.py").read_text(
        encoding="utf-8"
    )
    assert source.index("apply_auto_read_ahead()") < source.index("from pyrogram import idle")
