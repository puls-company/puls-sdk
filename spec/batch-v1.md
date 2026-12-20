# Puls Packed Wire Frames (V1)

Puls supports optional flat binary encodings on `Event`, `EmitBatchRequest`, `EmitBatchResponse`, and `View` to avoid per-field protobuf map and message reflection overhead on hot paths.

All lengths and counts use unsigned LEB128 (`uvarint`).

## 1. `packed_input` and `packed_values`

Used in `Event.packed_input` and `View.packed_values`.

```text
[count:uvarint]
repeat count times:
  [key_len:uvarint][key_bytes:UTF-8]
  [val_len:uvarint][val_bytes:V1 Scalar]
```

Rules:
- `count <= 64`.
- Every `key` MUST satisfy canonical `code` validation (`^[a-z][a-z0-9_]{0,63}$`, not `"true"`/`"false"`).
- Duplicate keys MUST be rejected.
- Every `val_bytes` MUST decode as one complete V1 scalar frame.
- Exact byte exhaustion is required (no trailing bytes).
- On `View`, receiving BOTH non-empty `packed_values` AND non-empty `values` is a protocol error.

## 2. `packed_events` (`EmitBatchRequest.packed_events`)

Used on `EmitStream` (and supported by `EmitBatch`).

```text
[version:1 byte = 0x01]
[count:uvarint]                      # 0..1024
repeat count times:
  [subject_len:uvarint][subject]
  [id_len:uvarint][id]
  [name_len:uvarint][name]
  [traceparent_len:uvarint][traceparent]
  [packed_input_len:uvarint][packed_input]
```

## 3. `packed_results` (`EmitBatchResponse.packed_results`)

Returned in positional 1:1 correspondence with `packed_events`.

```text
[version:1 byte = 0x01]
[count:uvarint]                      # must equal len(events)
repeat count times:
  [code:uvarint]                     # gRPC status code (0 = OK)
  if code == 0:
    [sequence:uvarint]               # must be > 0
  else:
    [msg_len:uvarint][msg_bytes]
```

## 4. Stripe sharding (optional optimization for high-concurrency SDKs)

Puls Computer partitions subjects into 16 partitions across 4 WAL stripes using 32-bit FNV-1a:

```text
h = 2166136261 (uint32)
for each byte b in subject:
    h = (h ^ uint32(b)) * 16777619
shard = (h & 15) >> 2   // 0..3
```

Coalescing SDKs (Go, Rust, .NET, JVM) should shard concurrent `Emit` queues into 4 shards using this function and cap each batch at **1 MiB** (`maxBatchBytes = 1 << 20`) and **≤ 1,024 events** to stay safely below the server's `2 MiB` `MaxRecvMsgSize`.
