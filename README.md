# Puls SDKs

Official public client SDKs and wire contracts for **Puls Computer** (`puls.subject.v1.Subjects`).

Every SDK exposes the same minimal, backend-first decision interface—`Connect`, `Subject`, `Emit`, and `Read`—with caller-owned exact scalar types, read-your-writes fencing (`After`), short-lived idempotency keys (`ID`), and explicit `Refused` vs. `Unknown` failure classification.

## Supported languages

| Language | Directory | Package | Status |
|---|---|---|---|
| **Go** | [`go/`](go/README.md) | `github.com/puls-company/puls-sdk/go` (`package puls`) | Reference implementation |
| **Rust** | `rust/` | `puls` (crates.io) | Planned (Tier 1) |
| **TypeScript / Node** | `ts/` | `@puls/sdk` (npm) | Planned (Tier 1) |
| **Java 17+ / Kotlin** | `jvm/` | `puls-sdk` / `puls-sdk-kotlin` (Maven Central) | Planned (Tier 1) |
| **C# / .NET** | `dotnet/` | `Puls.Sdk` (NuGet) | Planned (Tier 1) |
| **Python** | `python/` | `puls-sdk` (PyPI) | Planned (Tier 1) |

## Quick start (Go)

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

    // Emit an event (SDK auto-generates a valid retry ID unless puls.ID(...) is supplied).
    pos, err := player.Emit(ctx, "match_won", puls.Input{
        "points": puls.Int(15),
    })
    if err != nil {
        log.Fatal(err)
    }

    // Read-your-writes: wait until pos is applied, then evaluate the View.
    view, err := player.Read(ctx, "profile", puls.After(pos))
    if err != nil {
        log.Fatal(err)
    }

    xp, _ := view.Int("xp")
    fmt.Println("xp:", xp)
}
```

## Repository layout

- [`proto/puls/subject/v1/subjects.proto`](proto/puls/subject/v1/subjects.proto) — public versioned Protobuf wire contract.
- [`spec/sdk-contract.md`](spec/sdk-contract.md) — behavioral contract shared by every language SDK.
- [`spec/scalar-v1.md`](spec/scalar-v1.md) — exact 17-byte V1 binary scalar layout and validation rules.
- [`spec/batch-v1.md`](spec/batch-v1.md) — packed batch frame wire format (`packed_input`, `packed_events`, `packed_results`).
- [`conformance/scalars-v1.json`](conformance/scalars-v1.json) — authoritative golden valid and invalid scalar test vectors.
- [`go/`](go/README.md) — standalone Go SDK (`package puls`).

## Releases

Push a single semver tag `vX.Y.Z` (or run the **Release All SDKs** GitHub Action) to release every language in lockstep (automatically creating the `go/vX.Y.Z` Go submodule tag and publishing a unified GitHub Release).

Single-language hotfix releases are also supported with prefixed tags:
- `go/vX.Y.Z`
- `rust/vX.Y.Z`
- `ts/vX.Y.Z`
- `jvm/vX.Y.Z`
- `dotnet/vX.Y.Z`
- `python/vX.Y.Z`

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for trademark and attribution terms.
