# Puls Go SDK (`package puls`)

`github.com/puls-company/puls-sdk/go` is the official Go SDK for Puls Computer's `Emit` and `Read` decision RPCs.
It owns connection lifecycle, TLS and credential handling, caller-owned typed `Scalar` values, local validation, failure certainty classification, and transparent `Emit` micro-batching. It never evaluates Programs, holds subject state, or replays ambiguous mutations.

## Install

```sh
go get github.com/puls-company/puls-sdk/go
```

Requires Go 1.24 or later.

## Architecture and lifecycle

```text
application backend / CLI
    |  puls.Connect(ctx, puls.Config{Endpoint, Port, Credential})
    v
*puls.Conn                       one shared gRPC channel + 4-shard Emit batcher
    |  conn.Subject("player_42") (lightweight handle, zero network call)
    v
*puls.Subject
    |-- Emit(ctx, event, opts...) --> local validation --> permit gate
    |                                   |-- idle: lock-free unary Emit
    |                                   `-- concurrent: 4-shard EmitStream / EmitBatch
    |                                        `--> Position or *Error (Refused / Unknown)
    `-- Read(ctx, view, opts...)  --> local validation --> unary Read --> detached View
```

A single `*Conn` is shared safely across concurrent goroutines and `*Subject` handles.
`Connect` enables TLS 1.2+ with system trust and hostname verification by default (`Port` defaults to `"443"`), restricts plaintext to loopback hosts, and attaches the bearer credential per RPC without echoing it in errors.
`Conn.Close` idempotently refuses unsent queued Emits and drains pooled idle `EmitStream`s and shard timers before closing the gRPC channel.
Callers with an existing `grpc.ClientConnInterface` (such as tests and custom transports) use `New(cc, opts...)`, whose `Close` releases only SDK-owned streams and timers.

## Quick start

```go
package main

import (
	"context"
	"fmt"

	puls "github.com/puls-company/puls-sdk/go"
)

func main() {
	ctx := context.Background()
	conn, err := puls.Connect(ctx, puls.Config{
		Endpoint:   "puls.example.com",
		Port:       "443", // optional; defaults to 443
		Credential: token,
	})
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	player := conn.Subject("player_42")

	// Record an Event; SDK auto-generates a valid retry ID when puls.ID is omitted.
	pos, err := player.Emit(ctx, "match_won", puls.Input{
		"points": puls.Int(15),
	})
	if err != nil {
		if puls.Unknown(err) {
			// Admission state is uncertain; only retry if you passed an explicit puls.ID(...).
		}
		panic(err)
	}

	// Read-your-writes: wait until pos is applied, then evaluate the View.
	view, err := player.Read(ctx, "profile", puls.After(pos))
	if err != nil {
		panic(err)
	}
	xp, ok := view.Int("xp")
	fmt.Println(xp, ok)
}
```

## Guarantees

- **Owned scalar values.** `Input` is a flat `map[string]Scalar` (at most 64 fields) built with `Bool`, `Int`, `String`, `Decimal`, `Amount`, `Time`, and `Duration`, or from a tagged struct via `EncodeInput`. Callers must not mutate an `Input` while a call using it is in flight. Every returned `View` and `Scalar` is detached and caller-owned; use typed getters (`view.Int`, `view.String`, `view.Bool`, `view.Decimal`, `view.Amount`, `view.Time`, `view.Duration`) or `view.Decode(&dst)` with `puls:"field_name"` tags to read fields without coercion. `Scale` and `Unit` are preserved verbatim.
- **Retry IDs and certainty.** `Emit` returns `(Position, error)`. Supply an explicit deduplication key with `puls.ID("order_98765")` when you intend to retry an uncertain failure within the server's 2-minute WAL deduplication window. Every `Emit` error is a `*puls.Error` with a stable `Reason` and `Outcome`: `puls.Refused(err)` proves the attempt was never admitted (local validation, pre-send cancellation, or explicit server rejection), while `puls.Unknown(err)` means admission state is uncertain (disconnect, timeout after send, unavailable server, or malformed reply). The SDK never replays an ambiguous `Emit` automatically.
- **Read consistency.** `Read(ctx, "profile")` evaluates the latest applied snapshot without waiting behind queued Events. `Read(ctx, "profile", puls.After(pos))` fences on a same-subject `Position` returned by an earlier `Emit`.
- **Transparent micro-batching & connection pooling.** Solo `Emit` calls dispatch immediately via unary `Emit` with zero locks. Concurrent callers coalesce across 4 shards aligned to the server's 4 WAL stripes over pooled `EmitStream` RPCs (falling back automatically to `EmitBatch` and unary `Emit` if unsupported). Set `Config.Connections` (up to `16`) to spread batch shards and reads across multiple independent HTTP/2 sockets. Idle connections retain zero goroutines.

## Files and verification

- [connect.go](connect.go) — `Config`, `Connect`, `New`, options, TLS and endpoint validation.
- [client.go](client.go) — `Conn`, `Subject`, `Position`, `View`, `Emit`, `Read`, `ID`, and `After`.
- [value.go](value.go) — `Scalar`, `Kind`, `DecimalValue`, `AmountValue`, `Input`, and V1 binary/JSON codecs.
- [codec.go](codec.go) & [codec_test.go](codec_test.go) — `EncodeInput` and `View.Decode` struct-tag codecs with cached reflection plans.
- [error.go](error.go) — `Reason`, `Outcome`, `Error`, `Refused`, `Unknown`, and gRPC status mapping.
- [batcher.go](batcher.go), [shard.go](shard.go), [stream.go](stream.go), [cancel.go](cancel.go) — 4-shard `Emit` coalescing, stream pool, and atomic send/cancel coordination.
- [puls_test.go](puls_test.go) & [conformance_test.go](conformance_test.go) — unit, batcher, TLS, golden V1 scalar conformance, and optional live-server E2E checks.

Run verification from `go/`:

```sh
go vet ./...
go test -race -count=1 ./...
```
