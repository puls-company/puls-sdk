# Puls SDK

Official client SDKs for **Puls Computer** — record Events and read Views from your backend with exact scalar types, read-your-writes consistency, and clear retry semantics.

## Languages

| Language | Package | Documentation | Status |
|---|---|---|---|
| **Go** | `github.com/puls-company/puls-sdk/go` | [Go SDK Guide](go/README.md) | Available |
| **Rust** | `puls` | — | Planned |
| **TypeScript / Node** | `@puls/sdk` | — | Planned |
| **Java 17+ / Kotlin** | `puls-sdk` / `puls-sdk-kotlin` | — | Planned |
| **C# / .NET** | `Puls.Sdk` | — | Planned |
| **Python** | `puls-sdk` | — | Planned |

## Core Concepts

Every Puls SDK shares the same minimal API designed around two operations:

- **Connect** — Open one shared, authenticated connection (`TLS 1.2+` by default) and reuse it across your application.
- **Subject** — Create lightweight handles for individual entities (for example `player_42` or `account_7`) with no network round-trip.
- **Emit** — Record an Event for a Subject with optional typed input and an optional deduplication key (`ID`). Returns the accepted `Position`.
- **Read** — Evaluate a named View for a Subject against applied state. Pass `After(pos)` to wait until a prior `Emit` is visible (read-your-writes).
- **Exact Scalar Types** — Seven caller-owned value types (`Bool`, `Int`, `String`, `Decimal`, `Amount`, `Time`, `Duration`) with no floating-point precision loss or implicit type coercion.
- **Explicit Failure Outcomes** — Every `Emit` error distinguishes **Refused** (definitely not accepted) from **Unknown** (uncertain outcome — retry only with the same explicit `ID` and identical input).

## Quick Example (Go)

```sh
go get github.com/puls-company/puls-sdk/go
```

```go
package main

import (
	"context"
	"fmt"
	"log"

	puls "github.com/puls-company/puls-sdk/go"
)

func main() {
	ctx := context.Background()

	conn, err := puls.Connect(ctx, puls.Config{
		Endpoint:   "puls.example.com",
		Credential: token,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	player := conn.Subject("player_42")

	pos, err := player.Emit(ctx, "match_won", puls.Input{
		"points": puls.Int(15),
	})
	if err != nil {
		log.Fatal(err)
	}

	view, err := player.Read(ctx, "profile", puls.After(pos))
	if err != nil {
		log.Fatal(err)
	}

	xp, _ := view.Int("xp")
	fmt.Println("xp:", xp)
}
```

See the [Go SDK Guide](go/README.md) for full usage documentation, struct encoding/decoding, scalar types, error handling, and tuning options.

## Specifications & Contributing

Cross-language wire contracts, behavioral specifications, and conformance fixtures live in [`proto/`](proto/), [`spec/`](spec/), and [`conformance/`](conformance/). See [`AGENTS.md`](AGENTS.md) for contributor and porting guidelines.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution and trademark terms.
