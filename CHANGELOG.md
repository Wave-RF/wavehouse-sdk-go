# Changelog

## [Unreleased]

## [0.2.0] - 2026-12-19

### Breaking

- `InsertResult.Duplicates` and `RecordResult.Duplicate` are removed. The server now checks dedupe ids after it has answered the ingest request ([Wave-RF/WaveHouse#1023](https://github.com/Wave-RF/WaveHouse/pull/1023)), so it no longer says which records were duplicates: a repeated id is accepted, counted under `Succeeded`, and written once. Against a current server both fields were always zero. An older server's record marked only as a duplicate, which it had accepted, now comes back with `OK` set, so every record has `OK` or an `Error`; that server still doesn't count it under `Succeeded`.

### Streaming

- A stream takes the server's resume point, a frame with an `id:` and no `data:`, which the server sends as a stream opens with no point of its own and after a replay it sent whole ([Wave-RF/WaveHouse#1011](https://github.com/Wave-RF/WaveHouse/pull/1011)). It moves the point the next reconnect sends as `Last-Event-ID` and delivers no event, so a stream that has delivered no live event since a replay is no longer sent that whole replay again when it reconnects.
- A frame that can't be decoded is known by its place: its kind and its count among frames of that kind since the resume point, where a frame that moved the point is the first of its kind. The first failure at a place reconnects. A second failure there skips the frame and reports it to `OnDrop`, once for the place, which is remembered: a later failure there is skipped without a reconnect or a report. A frame there that decodes is delivered, since a replay can change between connections, and the places are forgotten when the resume point moves. A bad frame deep in a replay, where no frame carries an id, is now skipped instead of reconnecting each time the stream reaches it, and a stream gets past several in one replay. A replayed row no longer moves the resume point, and `OnDrop` reports an id only for a frame that carried one.
- After a schema frame is skipped, each row is skipped too and reported to `OnDrop`, once for its place, until a schema frame that decodes. Before, such a row was delivered under the earlier column names, or, on a connection with none, ended it, so the stream reconnected forever and delivered nothing.
- A stream that has been live and is refused with `401` on a reconnect waits one backoff, asks for its credential again and retries once; a second `401` before the stream is live again ends it, whatever failed in between. The server now ends a stream when its token expires and refuses a reconnect with an expired token ([Wave-RF/WaveHouse#1030](https://github.com/Wave-RF/WaveHouse/pull/1030)), and a token source that returns its cached token at the very expiry no longer loses the stream. The credential is asked for again from a `WithTokenSource`, or from a `WithHeaderFunc` whose `Authorization` no fixed token or operator key replaces; a header func that sets no `Authorization` costs one extra retry before the `401` ends the stream. A fixed `WithToken` or operator key still ends the stream at the first `401`.
- `Event.ID` is documented as what it is: a live row's own id, or for a replayed row, which the server sends without one, the point the stream resumed from (`""` when there was none).

## [0.1.0] - 2026-11-17

The first release. The SDK was imported from the `go-sdk` branch of WaveHouse ([Wave-RF/WaveHouse#434](https://github.com/Wave-RF/WaveHouse/pull/434)) and rewritten for the current server protocol; nothing of the pre-release API (`NewClient(Config)`, the namespace fields, the policy client, live queries) remains. Go 1.26 or newer; the runtime uses only the standard library.

### Client

- `New(baseURL, opts...)` with `WithToken`, `WithTokenSource`, `WithOperatorKey`, `WithHTTPClient`, `WithHeader`, `WithHeaderFunc`, `WithRetry` and `WithUserAgent`. Invalid options are all reported by `New` at once. A base URL with no scheme gets `http://` for a loopback host and `https://` for any other; a path, or a URL with a query or fragment, is refused.
- The token source and the header func run before every attempt, retries and stream connects included, so they must be cheap; caching is the implementer's job. Header precedence, lowest to highest: `WithHeader`, `WithHeaderFunc`, a call's own `Header`, then the SDK's (Content-Type, Accept, User-Agent, and Authorization when a token, token source result or operator key supplies one; with none, a caller's own `Authorization` header is sent).

### Queries, inserts, pipes and SQL

- `Client.From(table)` starts an immutable builder: `Select`, `SelectAll`, `Where(column, op, value)`, `OrderBy`, `GroupBy`, `Limit`, `TimeRange(column, from, to time.Time)`, `Last(column, d)`, `Count`, `Sum`, `Avg`, `Min`, `Max`, `CountDistinct`, `Aggregate` and `Header`, ending in `Scan(ctx, &rows)` (structs or maps) or `Fetch(ctx)` (`[]Row`, with `String`, `Int64`, `Uint64`, `Float64`, `Bool` and `Time` accessors). A misuse (an unknown operator or direction, an empty `In` list) is an error from `Scan`/`Fetch`, before anything is sent.
- `Select("*")` names a column called `*`; `SelectAll` reads every column the role may read. `GroupBy` sends only `group_by`, so select the key too to get it back ([Wave-RF/WaveHouse#295](https://github.com/Wave-RF/WaveHouse/issues/295)). No client-side default row limit: the server's `query.default_max_rows` applies.
- `Query.Insert` takes a struct, map or slice and always sends NDJSON, so every call returns a per-record `InsertResult`; rejected records also come back as an `*InsertError`. `InsertNDJSON` sends a pre-encoded body.
- `Client.Pipe(name).Param(...).Scan(ctx, &rows)` runs a pipe, `Exec` one that writes. `Client.SQL(query)` runs admin SQL with `Scan`, `Fetch` or `Exec`. 64-bit integers stay exact (`json.Number`).

### Streaming

- `Client.Subscribe(ctx, table, opts)` reads a table's live rows like `sql.Rows` (`Next`, `Event`, `Err`, `Close`) or as a channel (`Events`). It decodes the server's schema frames and positional rows into an `Event` (`Row()`, `Decode(dst)`), reconnects with backoff and `Last-Event-ID`, and replays from `Since` or a checkpointed `ResumeID`. Delivery is at-least-once.
- `OnState` reports the connection state; `OnDrop` reports a frame that was skipped after it failed to decode twice. A stream that drops before its first event resumes from the server's `Date`.

### Errors and retries

- Failures are `*APIError` with the server's `code`, `retryable` and `X-Request-Id`, matched with `errors.Is` (`ErrNotFound`, `ErrUnauthorized` and the other sentinels). `IsRetryable` tells you whether this call is safe to resend.
- Retries follow whether resending is safe: reads and ingest retry transport errors and retryable answers; a pipe call retries only the server's own `retryable:true`, a 429 or a 503 with `Retry-After`; raw SQL is never resent once its request may have reached the server. `Retry-After` is honoured, capped by `RetryPolicy.MaxBackoff`.
- `RetryPolicy.AttemptTimeout` (off by default) gives each attempt its own deadline, so a stalled attempt is retried instead of hanging the call; it matches `ErrAttemptTimeout`.
- A credentialed request never follows a redirect.

### Admin

- `Health`, `Version`, `Tables`, `TableSchema`, `RefreshSchema`, `DLQStats`, `ReloadSettings`, `Pipes` and `PipeDefinition`.

### Not in this release

- Live queries and pagination wait for server support ([Wave-RF/WaveHouse#951](https://github.com/Wave-RF/WaveHouse/issues/951), [Wave-RF/WaveHouse#452](https://github.com/Wave-RF/WaveHouse/issues/452)).
