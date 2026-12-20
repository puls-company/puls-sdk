# Puls Scalar Binary Format (V1)

Every scalar value transported in `puls.subject.v1` (`Event.input`, `Event.packed_input`, `ReadRequest.input`, `View.values`, `View.packed_values`) uses one canonical self-describing binary frame.

## Frame layout

```text
Offset  Size        Field
------  ----------  --------------------------------------------------------
0       1 byte      version        Must be 0x01
1       1 byte      reserved       Must be 0x00
2       1 byte      kind           Wire tag: 1..7 (see table below)
3       1 byte      scale          Fractional digits (0..9 for Decimal/Amount; 0 otherwise)
4       8 bytes     number         Signed 64-bit big-endian two's complement integer
12      4 bytes     nanosecond     Unsigned 32-bit big-endian integer (0..999,999,999 for Time; 0 otherwise)
16      1..2 bytes  text_length    Minimal unsigned LEB128 (uvarint) byte length of text
16+n    text_length text           Raw UTF-8 payload (String) or ASCII unit (Amount)
```

Minimum legal frame size is **17 bytes** (`text_length = 0`).
Maximum legal frame size is **4,114 bytes** (`16 + 2 + 4096`).

## Wire tags and invariants

| Tag | Kind | `scale` | `number` | `nanosecond` | `text` |
|---:|---|---|---|---|---|
| `1` | `Bool` | `0` | `0` (`false`) or `1` (`true`) | `0` | empty |
| `2` | `Int` | `0` | signed `int64` | `0` | empty |
| `3` | `String` | `0` | `0` | `0` | valid UTF-8, `0..4096` bytes |
| `4` | `Decimal` | `0..9` | signed `int64` coefficient (`coeff * 10^-scale`) | `0` | empty |
| `5` | `Amount` | `0..9` | nonnegative `int64` coefficient (`>= 0`) | `0` | canonical unit (`^[A-Z]{1,32}$`) |
| `6` | `Time` | `0` | UTC Unix seconds (`-62135596800..253402300799`, years `1..9999`) | `0..999999999` | empty |
| `7` | `Duration` | `0` | signed `int64` nanoseconds | `0` | empty |

## Strict decoding rules

Decoders MUST reject any frame that violates any rule:
- `len(frame) < 17` or `len(frame) > 4114`.
- `version != 1` or `reserved != 0`.
- `kind` outside `1..7`.
- `text_length` not minimally encoded as uvarint (`< 128` MUST use 1 byte; `128..4096` MUST use 2 bytes).
- `16 + len(uvarint) + text_length != len(frame)` (no truncation or trailing bytes).
- Any unused field (`scale`, `number`, `nanosecond`, `text`) non-zero.
- Invalid `Bool` payload (not `0` or `1`), invalid `scale` (`> 9`), negative `Amount`, invalid `Amount` unit, invalid UTF-8 `String`, or out-of-range `Time`.

## Canonical domain identifiers

- **Code** (subject ID, event name, view name, input/output field key, retry ID):
  `^[a-z][a-z0-9_]{0,63}$`, and MUST NOT be `"true"` or `"false"`.
- **Unit** (`Amount` unit):
  `^[A-Z]{1,32}$`.
- **Field count bound:** At most **64** named fields per `Input` or `View`.

## Conformance

All SDK implementations MUST pass every valid and invalid vector in [`conformance/scalars-v1.json`](../conformance/scalars-v1.json).
