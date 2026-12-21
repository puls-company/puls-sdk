# Puls SDKs — Agent Guide

This repository owns the **public** Puls Computer SDKs, the public `puls.subject.v1.Subjects` Protobuf contract, the wire specifications, and the cross-language conformance vectors.

## Core principles

1. **Zero private dependencies.** Every language SDK in this repository MUST be 100% standalone and buildable/testable publicly without access to the private `puls-computer` engine source.
2. **One minimal API across every language.** Every SDK exposes ONLY `Connect` → `Subject` → `Emit` + `Read` (plus `After` fencing, optional `ID` retry key, caller-owned 7-kind `Scalar` values, and typed `Refused` vs. `Unknown` errors). Do not expose `Watch`, raw protobuf types, or operator/management APIs.
3. **Never weaken wire compatibility.**
   - `proto/puls/subject/v1/subjects.proto` is backwards-compatible across all `v1` releases (`buf breaking`).
   - Every SDK MUST pass all valid and invalid vectors in `conformance/scalars-v1.json` byte-for-byte.
   - Never coerce between scalar kinds (e.g., never silently convert `Decimal`/`Amount` through IEEE-754 floating point, or `String` to `Int`).
4. **Security & certainty invariants.**
   - TLS 1.2+ with system trust and hostname verification is the default; plaintext is strictly limited to loopback addresses (`localhost`, `127.0.0.1`, `::1`).
   - Never echo credentials in errors, logs, or diagnostics.
   - Never automatically retry an `Emit` whose outcome is `Unknown`. Only pre-send local validation, pre-send cancellation, and explicit server pre-admission rejections (`InvalidArgument`, `Unauthenticated`, `PermissionDenied`, `ResourceExhausted`, `Unimplemented`) may classify as `Refused`.
   - Enforce a `2 MiB` message size limit and align client HTTP/2 keepalive (`Time: 30s`, `Timeout: 10s`, `PermitWithoutStream: false`) with Puls Computer's server policy.

## Porting a new language

Before porting a new language (`rust/`, `ts/`, `jvm/`, `dotnet/`, `python/`):
1. Read [`spec/sdk-contract.md`](spec/sdk-contract.md), [`spec/scalar-v1.md`](spec/scalar-v1.md), and [`spec/batch-v1.md`](spec/batch-v1.md).
2. Inspect the Go reference implementation in [`go/`](go/).
3. Generate protobuf stubs in a dedicated wire/internal namespace from `proto/puls/subject/v1/subjects.proto` (never expose generated wire types on the public SDK API; Go uses `go/proto` so Go servers and the Go SDK share a single protobuf file registration).
4. Implement the standalone V1 scalar codec and verify 100% pass against `conformance/scalars-v1.json`.
5. Implement unit tests + live conformance tests against `ghcr.io/puls-games/puls-game:hosted-stable`.
6. Wire the language into `.github/workflows/ci.yml` and add a tag-triggered `release-<lang>.yml` workflow using OIDC Trusted Publishing where supported.
7. Write a **usage-oriented** `<lang>/README.md` for application developers (install, quick start, connecting, emitting, reading, scalars, error handling/retries, tuning knobs). Do **not** include internal implementation details, internal file inventories, or internal shard/pool diagrams in public SDK READMEs; keep wire specs in `spec/` and maintainer guidance in `AGENTS.md`.

## Verification

- Go SDK: `make test-go` (runs `go vet`, `go test -race -count=1 ./...` including `conformance/scalars-v1.json`).
- Protobuf codegen: `make generate-go` (requires `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc`).
- Never hand-edit generated `*.pb.go` files.
