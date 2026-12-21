# Puls Go SDK

Official Go client (`package puls`) for **Puls Computer**.

Requires **Go 1.24** or later.

## Installation

```sh
go get github.com/puls-company/puls-sdk/go
```

Import as `puls`:

```go
import puls "github.com/puls-company/puls-sdk/go"
```

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	puls "github.com/puls-company/puls-sdk/go"
)

func main() {
	ctx := context.Background()

	conn, err := puls.Connect(ctx, puls.Config{
		Endpoint:   "puls.example.com",
		Credential: os.Getenv("PULS_TOKEN"),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	player := conn.Subject("player_42")

	// Emit an event for the subject.
	pos, err := player.Emit(ctx, "match_won", puls.Input{
		"points": puls.Int(15),
	})
	if err != nil {
		log.Fatal(err)
	}

	// Read a view fenced on the emitted position (read-your-writes).
	view, err := player.Read(ctx, "profile", puls.After(pos))
	if err != nil {
		log.Fatal(err)
	}

	xp, ok := view.Int("xp")
	fmt.Printf("xp=%d present=%v applied=%d\n", xp, ok, view.Applied().Sequence)
}
```

## Connecting

Create one `*puls.Conn` per Puls Computer node and share it across all goroutines in your service. Always call `conn.Close()` on shutdown.

```go
conn, err := puls.Connect(ctx, puls.Config{
	Endpoint:   "puls.example.com", // hostname or "https://puls.example.com:7447"
	Port:       "443",              // optional; defaults to "443" for TLS
	Credential: token,              // bearer token / API macaroon
})
if err != nil {
	return err
}
defer conn.Close()
```

### TLS & Local Development

- **TLS 1.2+** with system root certificates and hostname verification is enabled by default.
- Pass a custom `*tls.Config` in `Config.TLS` when using private root CAs or mTLS.
- Plaintext connections (`Insecure: true` or `http://...`) are allowed **only** for loopback addresses (`localhost`, `127.0.0.1`, `::1`):

```go
conn, err := puls.Connect(ctx, puls.Config{
	Endpoint:   "127.0.0.1",
	Port:       "7447",
	Credential: devToken,
	Insecure:   true,
})
```

### Using an Existing gRPC Connection

If your application manages its own `grpc.ClientConnInterface` (for example custom interceptors or in-memory test transports), wrap it with `puls.New`:

```go
conn := puls.New(grpcConn, puls.WithCredential(token))
defer conn.Close() // releases SDK resources without closing grpcConn
```

## Subjects

Obtain a subject handle with `conn.Subject(id)`. Creating a handle makes no network request and is safe for concurrent use across goroutines.

```go
player := conn.Subject("player_42")
fmt.Println(player.ID()) // "player_42"
```

Subject IDs, event codes, view codes, input field names, and retry IDs must be valid Puls codes: lowercase ASCII letters, digits, and underscores, starting with a letter (`[a-z][a-z0-9_]*`, 1–64 bytes).

## Emitting Events

`Emit` records an Event for the subject and returns the accepted `puls.Position`:

```go
pos, err := player.Emit(ctx, "match_won", puls.Input{
	"points": puls.Int(15),
	"region": puls.String("eu"),
})
```

Events with no input fields can omit `puls.Input`:

```go
pos, err := player.Emit(ctx, "daily_login")
```

Do not mutate a `puls.Input` map while an `Emit` or `Read` call using it is in flight.

### Idempotent Retries with `puls.ID`

When `puls.ID` is omitted, the SDK generates a fresh retry key automatically. Pass an explicit `puls.ID(key)` whenever you want to safely retry an uncertain failure (`puls.Unknown(err)`):

```go
pos, err := player.Emit(
	ctx,
	"checkout_completed",
	puls.Input{"total": puls.Amount(1999, 2, "USD")},
	puls.ID("order_98765"),
)
```

Retrying with the **same `puls.ID` and identical input** within the server's 2-minute deduplication window returns the original `Position` without applying the event twice.

### Encoding Structs as Input

Use `puls.EncodeInput` to build a validated `puls.Input` directly from a Go struct:

```go
type CheckoutEvent struct {
	Total    puls.AmountValue `puls:"total"`
	Coupon   *string          `puls:"coupon"` // nil pointers are omitted
	Internal string           `puls:"-"`      // ignored
}

input, err := puls.EncodeInput(CheckoutEvent{
	Total: puls.AmountValue{Coeff: 1999, Scale: 2, Unit: "USD"},
})
if err != nil {
	return err
}

pos, err := player.Emit(ctx, "checkout_completed", input, puls.ID("order_98765"))
```

## Reading Views

`Read` evaluates a named View against the subject's latest applied state:

```go
view, err := player.Read(ctx, "profile")
```

Pass `puls.After(pos)` to guarantee the View reflects at least `pos` from a prior `Emit` on the same subject:

```go
view, err := player.Read(ctx, "profile", puls.After(pos))
```

Views can also accept input parameters alongside `puls.After`:

```go
view, err := player.Read(
	ctx,
	"eligibility",
	puls.Input{"region": puls.String("eu")},
	puls.After(pos),
)
```

### Reading Individual Fields

Every typed getter returns `(value, ok)` and never coerces across scalar types (`ok` is `false` if the field is missing or has a different kind):

```go
xp, ok := view.Int("xp")
tier, ok := view.String("tier")
vip, ok := view.Bool("vip")
rate, ok := view.Decimal("rate")
balance, ok := view.Amount("balance")
seenAt, ok := view.Time("last_seen")
cooldown, ok := view.Duration("cooldown")
```

You can also inspect raw scalars, iterate fields, or check the applied position:

```go
applied := view.Applied() // puls.Position (Sequence == 0 if never mutated)
count := view.Len()
raw, ok := view.Get("xp")
all := view.Values()      // detached map[string]puls.Scalar copy

for name, scalar := range view.Fields() {
	fmt.Printf("%s = %s\n", name, scalar)
}
```

### Decoding Views into Structs

Use `view.Decode(&dst)` to populate a Go struct with strict scalar type checking (no implicit coercion):

```go
type Profile struct {
	XP       int64             `puls:"xp"`
	Tier     string            `puls:"tier"`
	Balance  puls.AmountValue  `puls:"balance"`
	Nickname *string           `puls:"nickname"` // remains nil if absent
	Local    string            `puls:"-"`        // ignored
}

var profile Profile
if err := view.Decode(&profile); err != nil {
	return err
}
```

Supported struct field types for both `EncodeInput` and `View.Decode` are `bool`, `int64`, `string`, `puls.DecimalValue`, `puls.AmountValue`, `time.Time`, `time.Duration`, `puls.Scalar`, and pointer variants (`*T`) for optional fields. Missing View fields leave the target struct field unchanged, and extra View fields are ignored.

## Scalar Types

All inputs and View outputs use Puls's 7 exact scalar types (at most 64 fields per `Input`):

| Kind | Constructor | Go getter / struct type | Notes |
|---|---|---|---|
| Bool | `puls.Bool(true)` | `bool` | Exact boolean |
| Int | `puls.Int(42)` | `int64` | Signed 64-bit integer |
| String | `puls.String("eu")` | `string` | Valid UTF-8, up to 4,096 bytes |
| Decimal | `puls.Decimal(-125, 2)` | `puls.DecimalValue` | Exact `Coeff * 10^-Scale` (`Scale` 0..9), e.g. `-1.25` |
| Amount | `puls.Amount(1999, 2, "USD")` | `puls.AmountValue` | Nonnegative `Coeff >= 0`, `Scale` 0..9, uppercase ASCII `Unit` (`[A-Z]{1,32}`) |
| Time | `puls.Time(t)` | `time.Time` | Normalized to UTC, years 1..9999, nanosecond precision |
| Duration | `puls.Duration(5 * time.Second)` | `time.Duration` | Signed nanosecond interval |

`puls.Scalar` and `puls.View` both implement `json.Marshaler` (and `puls.Scalar` implements `json.Unmarshaler`) for lossless JSON serialization.

## Error Handling & Safe Retries

SDK operations return a typed `*puls.Error` with a stable `Reason` and (for `Emit`) an `Outcome`. Credentials are never included in error messages.

For `Emit`, check `puls.Refused(err)` vs `puls.Unknown(err)`:

```go
pos, err := player.Emit(ctx, "checkout", input, puls.ID(orderID))
if err != nil {
	switch {
	case puls.Refused(err):
		// Guaranteed NOT accepted by the server (e.g. invalid input, auth failure,
		// overload, or context canceled before send). Do not blindly retry invalid input.
		return err

	case puls.Unknown(err):
		// Uncertain outcome (e.g. network drop or timeout after send).
		// Safe to retry ONLY with the exact same puls.ID(orderID) and identical input.
		return retryWithSameID(ctx, player, orderID, input)
	}
}
```

Inspect specific failure reasons or context causes with standard `errors.As` and `errors.Is`:

```go
var sdkErr *puls.Error
if errors.As(err, &sdkErr) {
	switch sdkErr.Reason {
	case puls.ReasonUnauthenticated, puls.ReasonPermissionDenied:
		// refresh or fix credentials
	case puls.ReasonOverloaded:
		// back off before retrying
	case puls.ReasonInvalidInput:
		// fix request payload
	}
}

if errors.Is(err, context.DeadlineExceeded) {
	// caller deadline expired
}
```

Available reasons: `ReasonInvalidInput`, `ReasonUnauthenticated`, `ReasonPermissionDenied`, `ReasonOverloaded`, `ReasonViewFailed`, `ReasonCanceled`, `ReasonDeadlineExceeded`, `ReasonUnavailable`, `ReasonProtocol`, and `ReasonInternal`.

## Performance & Concurrency Options

With default settings, a single `*puls.Conn` sends idle `Emit` calls immediately and automatically batches concurrent `Emit` calls for high throughput with no extra code required.

For high-throughput workloads, you can tune concurrency and connection count in `puls.Config`:

```go
conn, err := puls.Connect(ctx, puls.Config{
	Endpoint:    "puls.example.com",
	Credential:  token,
	Connections: 4, // open up to 16 parallel connections for high-throughput services
	Batch: puls.BatchConfig{
		MaxBatch:    256,                  // max events per batch (up to 1024)
		MaxWait:     250 * time.Microsecond, // max coalescing linger window
		MaxInFlight: 16,                   // max concurrent in-flight batches
		MaxPending:  256,                  // max concurrent Emit callers waiting for admission
	},
})
```

To disable batching and send every `Emit` individually, set `DisableBatch: true` (or pass `puls.WithoutBatching()` to `puls.New`).

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution and trademark terms.
