# ThunderF2L upstream compatibility upgrade

This fork is being upgraded in compatibility-focused phases. The upstream tree is
not merged wholesale because this fork has its own streaming API, player, bot UI,
force-subscription behavior, and Render deployment configuration.

## Ported in this branch

### Capacity and operation reliability
- Token-aware process-wide stream admission with an explicit numeric override.
- Bounded secondary Telegram client startup and WZGram read-ahead tuning applied
  before Telegram client imports.
- HTTP 429 plus Retry-After when the global stream limit is reached.
- MongoDB client-side operation timeouts, respecting explicit URI/client overrides.
- Bounded caches for known users, authorization and ban lookups, with mutation
  invalidation and collision-safe user/channel ban cache keys.
- Bounded FloodWait retry budgets and absolute operation deadlines.

### Streaming and player
- Sticky per-file client affinity with bounded cache size and automatic invalidation
  when a Telegram client leaves the pool.
- Client failover before response headers are sent; once bytes are committed, the
  connection is closed rather than silently switching to a different representation.
- ByteStreamer resumes at the exact next Telegram chunk after mid-stream stalls,
  FloodWaits, and file-reference refresh, with bounded retry budgets.
- Existing Range, ETag, If-None-Match, If-Range, and HEAD behavior is retained.
- Inline playback is restricted to passive audio/video/image MIME types; active
  formats such as HTML and SVG are forced to attachment.
- Download filenames receive safe ASCII and UTF-8 Content-Disposition forms.
- Existing `/f/` and `/watch/f/` links remain supported.

### Queue and background processing
- Per-user queue limits prevent one requester from filling the global queue;
  channel-originated jobs are exempt from the per-user cap.
- Priority work is served promptly, with a bounded priority burst so regular users
  cannot starve during sustained premium traffic.
- FloodWait and FloodPremiumWait retries preserve queued work and queue accounting.
- Canonical-file ingest uses per-process locks plus MongoDB TTL claims, validates
  existing Telegram copies, and retries ambiguous/duplicate writes before creating
  replacement records.
- Canonical record touches are coalesced and flushed in the background and drained
  during shutdown.

### Operations and diagnostics
- Graceful `/restart` requests normal service shutdown before process replacement.
- Repeated Telegram transport warnings are summarized instead of flooding logs.
- Configured secrets, including the integration API key, are redacted from logs.
- Log storage uses safer directory handling.
- A compatible startup benchmark is included.

## Preserved fork-specific behavior

- Authenticated `/api/v1/stream-link` endpoint using `X-API-Key`.
- Existing canonical-file storage and `/f/` plus `/watch/f/` public links.
- Existing welcome UI, force-subscription flow, playback guidance, and owner speedtest.
- Existing Render configuration and runtime entry points.
- Existing API response fields and player URLs remain unchanged.

## Remaining validation before production rollout

1. Complete the current GitHub Actions matrix on the final branch head (Windows,
   Ubuntu, and type-check).
2. Run the repository's startup and streaming benchmarks with realistic Telegram
   credentials and compare throughput, memory, and first-byte latency.
3. Verify authenticated `/api/v1/stream-link`, canonical reuse, Range playback,
   seeking, HEAD, and player fallback against the live Render service.
4. Review MongoDB claim expiry and duplicate-write behavior under a multi-process
   race using the production storage schema.
5. Roll out only after the above checks pass; monitor Render logs and concurrent
   playback before increasing capacity settings.

No production deployment is triggered by this branch. The existing Render service
and production `main` branch remain untouched until the upgrade is reviewed,
validated, and explicitly approved for rollout.
