# Puls SDK Behavioral Contract

This specification defines the public interface and runtime guarantees every language SDK in `puls-sdk` MUST implement.

## 1. Surface: two operations only

Every SDK exposes:
1. **`Connect(Config) -> Conn`** — one reusable authenticated gRPC connection.
2. **`Conn.Subject(id) -> Subject`** — lightweight, zero-RPC, concurrency-safe handle bound to one subject ID.
3. **`Subject.Emit(event, [Input], [ID]) -> Position`** — admits an Event to the subject's WAL and returns its accepted `Position`.
4. **`Subject.Read(view, [Input], [After(pos)]) -> View`** — evaluates a named View against an applied snapshot and returns the detached flat-map `View` plus its observed `Applied` position.

SDKs MUST NOT expose `Watch`, generated protobuf wire types, or HTTP operator/management APIs.

## 2. Transport, TLS, and limits

- **Default TLS:** TLS 1.2+ with system root trust and hostname verification. Default port is `443` when omitted.
- **Plaintext restriction:** Plaintext (`Insecure: true` or `http://` origin) MUST be allowed ONLY for loopback hosts (`localhost`, `127.0.0.1`, `::1`). Any remote plaintext config MUST fail closed locally.
- **Custom TLS:** Support custom root CA / TLS config for private deployments without lowering minimum TLS below 1.2.
- **Credentials:** Sent via `authorization: Bearer <credential>` metadata per RPC. Reject empty, whitespace, non-printable, or > 16 KiB credentials locally. Never echo credentials in errors or logs. Strip/ignore ambient caller `authorization` headers on `Connect`-owned connections so duplicate headers are never sent.
- **Message size bounds:** Set max send and receive message sizes to **2 MiB** (`2 << 20`).
- **HTTP/2 Keepalive:** Configure client keepalive `Time: 30s`, `Timeout: 10s`, `PermitWithoutStream: false` to match Puls Computer's server enforcement policy (`MinTime: 10s`).
- **Close safety:** `Conn.Close()` MUST be idempotent, refuse any unsent queued `Emit`s (`OutcomeRefused`), stop all background timers/streams immediately, and cause subsequent `Emit`/`Read` calls to fail fast as `ReasonUnavailable` (`OutcomeRefused` for `Emit`).

## 3. Caller-owned values

- Seven exact scalar kinds: `Bool`, `Int` (`int64`), `String` (UTF-8 ≤ 4,096B), `Decimal` (`int64` coeff + `uint8` scale `0..9`), `Amount` (nonnegative `int64` coeff + `uint8` scale `0..9` + uppercase unit `^[A-Z]{1,32}$`), `Time` (UTC instant, years `1..9999`, nanosecond precision), `Duration` (`int64` nanoseconds).
- `Input` is a flat map of at most 64 named scalars. Validate and serialize synchronously before taking permits or sending.
- `View` is a detached flat map of scalars with typed non-coercing accessors (`Bool`, `Int`, `String`, `Decimal`, `Amount`, `Time`, `Duration`, `Get`, `Values`/`Fields`, `Len`, `Applied`).

## 4. Retry IDs and `After` fencing

- **Retry ID (`ID`):** Every `Emit` requires a canonical `code` ID (`^[a-z][a-z0-9_]{0,63}$`, not `"true"`/`"false"`). When the caller omits `ID`, the SDK MUST auto-generate a globally unique valid `code` ID (e.g. `e_<24-random-hex>_<counter-hex>`). When supplied, the server deduplicates `(subject, id)` for 2 minutes.
- **`After` fence:** On `Read`, `After(pos)` requires `pos.Subject == subject` and `pos.Sequence > 0` (validated locally). The server waits until that subject applies at least `pos.Sequence` before evaluating the View. Validate that the returned `Applied.Subject == subject` and `Applied.Sequence >= pos.Sequence`.
- **Untouched subjects:** An unfenced `Read` on a subject with zero prior events validly returns `Applied.Sequence == 0`. `Emit` MUST always return `Sequence > 0` and `Subject == subject`.

## 5. Typed errors & failure certainty

Every SDK failure MUST expose a stable `Reason` and (for `Emit`) an `Outcome`:

| Reason | gRPC status | `Emit` Outcome |
|---|---|---|
| `invalid_input` | Local validation / `InvalidArgument` | `Refused` |
| `unauthenticated` | `Unauthenticated` | `Refused` |
| `permission_denied` | `PermissionDenied` | `Refused` |
| `overloaded` | `ResourceExhausted` | `Refused` |
| `view_failed` | `FailedPrecondition` (`Read` only) | `None` |
| `canceled` | Local pre-send cancel / post-send `Canceled` | `Refused` if proven unsent; `Unknown` after send |
| `deadline_exceeded` | Local pre-send expiry / post-send `DeadlineExceeded` | `Refused` if proven unsent; `Unknown` after send |
| `unavailable` | `Unavailable` / transport disconnect / closed conn | `Refused` if closed before send; `Unknown` otherwise |
| `protocol` | `Unimplemented` / malformed or mismatched wire reply | `Refused` on `Unimplemented`; `Unknown` on malformed `Emit` reply |
| `internal` | `Internal` / other unknown status | `Unknown` |

Rules:
- Never automatically retry an `Emit` after possible submission.
- Sanitize and cap remote error messages (≤ 256 bytes, strip ASCII control characters).
- On `EmitStream`, if `Send` returns `EOF`, always call `Recv` to surface the server's real gRPC status error before classifying or falling back.
