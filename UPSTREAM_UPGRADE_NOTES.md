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
- Bounded caches for known users and ban lookups, with mutation invalidation.
- Bounded FloodWait retry budgets and absolute operation deadlines.

### HTTP and player safety
- Existing Range, ETag, If-None-Match, If-Range, and HEAD handling is retained.
- Inline playback is restricted to passive audio/video/image MIME types; active
  formats such as HTML and SVG are forced to attachment.
- Download filenames receive safe ASCII and UTF-8 Content-Disposition forms.
- Existing `/f/` and `/watch/f/` links remain supported.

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

## Remaining upstream work

1. Port sticky client affinity and mid-stream stall/failover recovery, with tests
   proving that a client switch resumes at the correct byte offset.
2. Port queue fairness, bounded per-user work, and Telegram background-processing
   improvements without changing this fork's request and batch interfaces.
3. Port the remaining canonical-file distributed-claim and ambiguous-write recovery
   improvements after compatibility tests against this fork's storage schema.
4. Run streaming concurrency and startup benchmarks, then verify the deployed
   service's playback and authenticated API behavior.

No production deployment is triggered by this branch. The existing Render service
and production `main` branch remain untouched until the upgrade is reviewed,
validated, and explicitly approved for rollout.
