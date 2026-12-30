# ThunderF2L upstream compatibility upgrade

This fork is upgraded in compatibility-focused phases rather than by replacing its
custom code with the upstream tree.

## Phase 1: capacity and operation reliability

- `MAX_CONCURRENT_STREAMS_TOTAL=auto` derives a process-wide admission limit
  from configured Telegram token count, with an explicit numeric override (0 disables it).
- `MAX_CONCURRENT_CLIENT_STARTUPS=4` bounds simultaneous secondary-client handshakes.
- `WZGRAM_MAX_READ_AHEAD=auto` is set before Telegram clients are imported and
  scales read-ahead with the configured token count.
- Requests beyond the process-wide stream cap receive HTTP 429 with Retry-After.
- MongoDB uses an 8-second client-side operation timeout unless `timeoutMS`
  is explicitly set in the connection URI or client options. Index creation has a
  separate 300-second budget so a larger existing database can still build indexes.

The existing welcome UI, force-subscription flow, player guidance, stream failover,
legacy links, and authenticated `/api/v1/stream-link` endpoint remain part of
this fork and are covered by the regression suite.

## Next compatibility phases

1. Port upstream HTTP Range/ETag/HEAD and player security/fallback improvements.
2. Extend streaming recovery with sticky routing and mid-stream failover without
   regressing the existing Phase 1 failover path.
3. Port database operation caching and queue/flood-wait improvements.
4. Port shortener validation, log redaction, graceful restart, and diagnostics.
5. Run concurrency/playback benchmarks before production rollout.

No production deployment is triggered by this branch.
