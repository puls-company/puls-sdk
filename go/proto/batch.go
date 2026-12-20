package proto

import (
	"encoding/binary"
	"errors"
)

const (
	packedBatchVersion1  = 1
	MaxPackedBatchEvents = 1024
)

// ErrPackedBatch reports a malformed packed_events or packed_results wire frame.
var ErrPackedBatch = errors.New("proto: invalid packed batch frame")

// PackedEvent carries one decoded event from a packed_events wire frame.
type PackedEvent struct {
	Subject     string
	ID          string
	Code        string
	Traceparent string
	PackedInput []byte
}

// PackedResult carries one decoded per-item outcome from a packed_results wire frame.
type PackedResult struct {
	Sequence uint64
	Code     uint32
	Message  string
}

// AppendPackedEventsHeader appends the v1 packed_events header for count items.
func AppendPackedEventsHeader(dst []byte, count int) []byte {
	dst = append(dst, packedBatchVersion1)

	return binary.AppendUvarint(dst, uint64(count))
}

// AppendPackedEvent appends one Event into a packed_events binary batch frame.
func AppendPackedEvent(dst []byte, ev PackedEvent) []byte {
	dst = appendLenString(dst, ev.Subject)
	dst = appendLenString(dst, ev.ID)
	dst = appendLenString(dst, ev.Code)
	dst = appendLenString(dst, ev.Traceparent)
	dst = binary.AppendUvarint(dst, uint64(len(ev.PackedInput)))

	return append(dst, ev.PackedInput...)
}

// DecodePackedEventsInto decodes a v1 packed_events binary batch frame into dst
// using a single backing string allocation for all item strings.
func DecodePackedEventsInto(raw []byte, dst []PackedEvent) ([]PackedEvent, error) {
	if len(raw) < 2 || raw[0] != packedBatchVersion1 {
		return dst, ErrPackedBatch
	}

	backing := string(raw)
	count, n := binary.Uvarint(raw[1:])
	if n <= 0 || count > MaxPackedBatchEvents {
		return dst, ErrPackedBatch
	}

	off := 1 + n
	for range count {
		var (
			ev PackedEvent
			ok bool
		)
		ev.Subject, off, ok = takeLenString(backing, raw, off)
		if !ok {
			return dst, ErrPackedBatch
		}

		ev.ID, off, ok = takeLenString(backing, raw, off)
		if !ok {
			return dst, ErrPackedBatch
		}

		ev.Code, off, ok = takeLenString(backing, raw, off)
		if !ok {
			return dst, ErrPackedBatch
		}

		ev.Traceparent, off, ok = takeLenString(backing, raw, off)
		if !ok {
			return dst, ErrPackedBatch
		}

		inLen, m := binary.Uvarint(raw[off:])
		if m <= 0 {
			return dst, ErrPackedBatch
		}

		off += m
		if inLen > uint64(len(raw)-off) {
			return dst, ErrPackedBatch
		}

		if inLen > 0 {
			ev.PackedInput = raw[off : off+int(inLen)]
			off += int(inLen)
		}

		dst = append(dst, ev)
	}

	if off != len(raw) {
		return dst, ErrPackedBatch
	}

	return dst, nil
}

// AppendPackedResultsHeader appends the v1 packed_results header for count items.
func AppendPackedResultsHeader(dst []byte, count int) []byte {
	dst = append(dst, packedBatchVersion1)

	return binary.AppendUvarint(dst, uint64(count))
}

// AppendPackedResultOK appends one successful sequence outcome to dst.
func AppendPackedResultOK(dst []byte, seq uint64) []byte {
	dst = append(dst, 0)

	return binary.AppendUvarint(dst, seq)
}

// AppendPackedResultErr appends one non-zero gRPC error code and message to dst.
func AppendPackedResultErr(dst []byte, code uint32, msg string) []byte {
	dst = binary.AppendUvarint(dst, uint64(code))

	return appendLenString(dst, msg)
}

// DecodePackedResultsInto decodes a v1 packed_results binary batch frame into dst.
func DecodePackedResultsInto(raw []byte, dst []PackedResult) ([]PackedResult, error) {
	if len(raw) < 2 || raw[0] != packedBatchVersion1 {
		return dst, ErrPackedBatch
	}

	count, n := binary.Uvarint(raw[1:])
	if n <= 0 || count > MaxPackedBatchEvents {
		return dst, ErrPackedBatch
	}

	off := 1 + n
	for range count {
		codeVal, m := binary.Uvarint(raw[off:])
		if m <= 0 || codeVal > 0xffffffff {
			return dst, ErrPackedBatch
		}

		off += m
		if codeVal == 0 {
			seq, sn := binary.Uvarint(raw[off:])
			if sn <= 0 {
				return dst, ErrPackedBatch
			}

			off += sn
			dst = append(dst, PackedResult{Sequence: seq})
			continue
		}

		msgLen, mn := binary.Uvarint(raw[off:])
		if mn <= 0 {
			return dst, ErrPackedBatch
		}

		off += mn
		if msgLen > uint64(len(raw)-off) {
			return dst, ErrPackedBatch
		}

		msg := ""
		if msgLen > 0 {
			msg = string(raw[off : off+int(msgLen)])
			off += int(msgLen)
		}

		dst = append(dst,
			PackedResult{
				Code:    uint32(codeVal),
				Message: msg,
			},
		)
	}

	if off != len(raw) {
		return dst, ErrPackedBatch
	}

	return dst, nil
}

// appendLenString appends a uvarint length prefix followed by s.
func appendLenString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))

	return append(dst, s...)
}

// takeLenString extracts one length-prefixed substring from backing at off.
func takeLenString(backing string, raw []byte, off int) (string, int, bool) {
	size, n := binary.Uvarint(raw[off:])
	if n <= 0 {
		return "", off, false
	}

	off += n
	if size > uint64(len(raw)-off) {
		return "", off, false
	}

	end := off + int(size)

	return backing[off:end], end, true
}
