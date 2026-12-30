"""Auto-tuned WZGram read-ahead and stream capacity defaults."""

import os
import re

from Thunder.utils import config_values
from Thunder.utils.config_values import clean_bot_token

MIN_STREAM_CAP = 16
MIN_READ_AHEAD = 64
READ_AHEAD_PER_TOKEN = 16
_TOKEN_KEY_RE = re.compile(r"^MULTI_TOKEN[0-9]+$")
_AUTO_READ_AHEAD: str | None = None


def _strip_quotes(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
        return value[1:-1].strip()
    return value


def configured_token_count() -> int:
    """Count the primary token plus valid configured secondary token slots."""
    primary, _ = clean_bot_token(os.getenv("BOT_TOKEN"), "")
    count = 1 if primary else 0
    for key, value in os.environ.items():
        if _TOKEN_KEY_RE.fullmatch(key):
            token, _ = clean_bot_token(value, "")
            if token:
                count += 1
    return max(1, count)


def auto_stream_cap(token_count: int | None = None) -> int:
    count = configured_token_count() if token_count is None else token_count
    return max(MIN_STREAM_CAP, count)


def auto_read_ahead(token_count: int | None = None) -> int:
    count = configured_token_count() if token_count is None else token_count
    return max(MIN_READ_AHEAD, READ_AHEAD_PER_TOKEN * count)


def auto_env_int(name: str, auto_value: int, *, minimum: int | None = None) -> int:
    """Read an integer override, accepting matching quotes and the value 'auto'."""
    raw = _strip_quotes(os.getenv(name, ""))
    if not raw or raw.lower() == "auto":
        return auto_value
    if not raw.isascii() or not re.fullmatch(r"-?[0-9]+", raw):
        config_values.PROBLEMS.append(f"{name} must be a whole number, not {raw!r}")
        return auto_value
    try:
        value = int(raw)
    except ValueError:
        config_values.PROBLEMS.append(f"{name} is too large to parse as a whole number")
        return auto_value
    if minimum is not None and value < minimum:
        config_values.PROBLEMS.append(f"{name} must be at least {minimum}, not {value}")
        return auto_value
    return value


def apply_auto_read_ahead() -> None:
    """Set WZGRAM_MAX_READ_AHEAD before importing the Telegram client library."""
    global _AUTO_READ_AHEAD
    raw = os.getenv("WZGRAM_MAX_READ_AHEAD")
    cleaned = _strip_quotes(raw) if raw is not None else ""
    if cleaned and cleaned.lower() != "auto" and raw != _AUTO_READ_AHEAD:
        try:
            if not cleaned.isascii() or not cleaned.isdecimal():
                raise ValueError
            parsed = int(cleaned)
            if parsed < 1:
                raise ValueError
        except ValueError:
            problem = "WZGRAM_MAX_READ_AHEAD must be a positive whole number"
            if problem not in config_values.PROBLEMS:
                config_values.PROBLEMS.append(problem)
        else:
            os.environ["WZGRAM_MAX_READ_AHEAD"] = str(parsed)
            _AUTO_READ_AHEAD = None
            return
    value = str(auto_read_ahead())
    os.environ["WZGRAM_MAX_READ_AHEAD"] = value
    _AUTO_READ_AHEAD = value
