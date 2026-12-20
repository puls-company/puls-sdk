package puls

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	scalarBinaryVersion byte   = 1
	maxStringBytes             = 4096
	maxBinaryBytes             = 16 + 2 + maxStringBytes
	maxScale            uint8  = 9
	maxCodeLength              = 64
	maxUnitLength              = 32
	maxInputFields             = 64
	minTimeSeconds      int64  = -62135596800
	maxTimeSeconds      int64  = 253402300799
	invalidTimeNsec     uint32 = 1_000_000_000
)

// Kind identifies which of the seven exact Puls scalar families a Scalar holds.
type Kind uint8

const (
	KindInvalid Kind = iota
	KindBool
	KindInt
	KindString
	KindDecimal
	KindAmount
	KindTime
	KindDuration
)

// String returns the canonical lowercase name of k.
func (k Kind) String() string {
	switch k {
	case KindBool:
		return "bool"

	case KindInt:
		return "int"

	case KindString:
		return "string"

	case KindDecimal:
		return "decimal"

	case KindAmount:
		return "amount"

	case KindTime:
		return "time"

	case KindDuration:
		return "duration"

	default:
		return "invalid"
	}
}

// DecimalValue holds an exact signed base-10 fixed-point value (Coeff * 10^-Scale).
type DecimalValue struct {
	Coeff int64
	Scale uint8
}

// String formats d as an exact base-10 decimal string without floating-point conversion.
func (d DecimalValue) String() string {
	return formatScaled(d.Coeff, d.Scale)
}

// AmountValue holds an exact nonnegative fixed-point quantity in a named unit.
type AmountValue struct {
	Coeff int64
	Scale uint8
	Unit  string
}

// String formats a as an exact fixed-point value followed by its unit.
func (a AmountValue) String() string {
	return formatScaled(a.Coeff, a.Scale) + " " + a.Unit
}

// Scalar is a caller-owned, immutable typed value in one of the seven Puls scalar
// families. The zero Scalar is invalid.
type Scalar struct {
	kind  Kind
	scale uint8
	num   int64
	nsec  uint32
	text  string
}

// Bool creates a Boolean Scalar.
func Bool(v bool) Scalar {
	var n int64
	if v {
		n = 1
	}

	return Scalar{
		kind: KindBool,
		num:  n,
	}
}

// Int creates a signed 64-bit integer Scalar.
func Int(v int64) Scalar {
	return Scalar{
		kind: KindInt,
		num:  v,
	}
}

// String creates a UTF-8 String Scalar (at most 4,096 bytes).
func String(v string) Scalar {
	return Scalar{
		kind: KindString,
		text: v,
	}
}

// Decimal creates an exact fixed-point Decimal Scalar (Coeff * 10^-Scale, scale 0..9).
func Decimal(coeff int64, scale uint8) Scalar {
	return Scalar{
		kind:  KindDecimal,
		scale: scale,
		num:   coeff,
	}
}

// Amount creates an exact nonnegative Amount Scalar in a named unit (scale 0..9).
func Amount(coeff int64, scale uint8, unit string) Scalar {
	return Scalar{
		kind:  KindAmount,
		scale: scale,
		num:   coeff,
		text:  unit,
	}
}

// Time creates a UTC instant Scalar (years 1..9999, nanosecond precision).
func Time(v time.Time) Scalar {
	utc := v.UTC()
	sec := utc.Unix()
	if sec < minTimeSeconds || sec > maxTimeSeconds {
		return Scalar{
			kind: KindTime,
			nsec: invalidTimeNsec,
		}
	}

	return Scalar{
		kind: KindTime,
		num:  sec,
		nsec: uint32(utc.Nanosecond()),
	}
}

// Duration creates a signed 64-bit nanosecond Duration Scalar.
func Duration(v time.Duration) Scalar {
	return Scalar{
		kind: KindDuration,
		num:  int64(v),
	}
}

// Kind reports the scalar family of s, or KindInvalid for the zero Scalar.
func (s Scalar) Kind() Kind {
	return s.kind
}

// Valid reports whether s satisfies Puls's V1 scalar representation rules.
func (s Scalar) Valid() bool {
	return validateScalar(s) == nil
}

// Bool returns the Boolean value when s is KindBool.
func (s Scalar) Bool() (bool, bool) {
	if s.kind != KindBool {
		return false, false
	}

	return s.num == 1, true
}

// Int returns the int64 value when s is KindInt.
func (s Scalar) Int() (int64, bool) {
	if s.kind != KindInt {
		return 0, false
	}

	return s.num, true
}

// Text returns the string value when s is a valid KindString.
func (s Scalar) Text() (string, bool) {
	if s.kind != KindString || !validString(s.text) {
		return "", false
	}

	return s.text, true
}

// Decimal returns the exact coefficient and scale when s is a valid KindDecimal.
func (s Scalar) Decimal() (DecimalValue, bool) {
	if s.kind != KindDecimal || s.scale > maxScale {
		return DecimalValue{}, false
	}

	return DecimalValue{
		Coeff: s.num,
		Scale: s.scale,
	}, true
}

// Amount returns the exact coefficient, scale, and unit when s is a valid KindAmount.
func (s Scalar) Amount() (AmountValue, bool) {
	if s.kind != KindAmount ||
		s.num < 0 ||
		s.scale > maxScale ||
		!validUnit(s.text) {
		return AmountValue{}, false
	}

	return AmountValue{
		Coeff: s.num,
		Scale: s.scale,
		Unit:  s.text,
	}, true
}

// Time returns the UTC instant when s is a valid KindTime.
func (s Scalar) Time() (time.Time, bool) {
	if s.kind != KindTime || s.nsec >= invalidTimeNsec {
		return time.Time{}, false
	}

	return time.Unix(s.num, int64(s.nsec)).UTC(), true
}

// Duration returns the elapsed interval when s is KindDuration.
func (s Scalar) Duration() (time.Duration, bool) {
	if s.kind != KindDuration {
		return 0, false
	}

	return time.Duration(s.num), true
}

// Equal reports whether s and other are both valid and carry the exact same
// kind, descriptor, and payload.
func (s Scalar) Equal(other Scalar) bool {
	return s.Valid() && other.Valid() && s == other
}

// String renders s for human-readable diagnostics without floating-point coercion.
func (s Scalar) String() string {
	switch s.kind {
	case KindBool:
		if v, ok := s.Bool(); ok {
			return strconv.FormatBool(v)
		}

	case KindInt:
		return strconv.FormatInt(s.num, 10)

	case KindString:
		if v, ok := s.Text(); ok {
			return v
		}

	case KindDecimal:
		if v, ok := s.Decimal(); ok {
			return v.String()
		}

	case KindAmount:
		if v, ok := s.Amount(); ok {
			return v.String()
		}

	case KindTime:
		if v, ok := s.Time(); ok {
			return v.Format(time.RFC3339Nano)
		}

	case KindDuration:
		return time.Duration(s.num).String()
	}

	return "<invalid>"
}

// MarshalJSON encodes Bool, Int, and String as JSON primitives and Decimal,
// Amount, Time, and Duration using Puls's canonical lossless V1 scalar frame.
func (s Scalar) MarshalJSON() ([]byte, error) {
	if err := validateScalar(s); err != nil {
		return nil, err
	}

	switch s.kind {
	case KindBool:
		return json.Marshal(s.num == 1)

	case KindInt:
		return json.Marshal(s.num)

	case KindString:
		return json.Marshal(s.text)

	default:
		var buf [64]byte
		frame, err := encodeScalar(buf[:0], s)
		if err != nil {
			return nil, err
		}

		return json.Marshal(
			struct {
				Scalar []byte `json:"scalar"`
			}{Scalar: frame},
		)
	}
}

// UnmarshalJSON decodes a native JSON Bool/Int/String or canonical V1 scalar frame.
func (s *Scalar) UnmarshalJSON(data []byte) error {
	if s == nil {
		return errInvalidScalar
	}

	data = bytes.TrimSpace(data)
	if len(data) == 0 || len(data) > 6*maxStringBytes+2 {
		return errInvalidScalar
	}

	var next Scalar
	switch data[0] {
	case '{':
		var frame struct {
			Scalar []byte `json:"scalar"`
		}
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&frame); err != nil {
			return err
		}

		if err := dec.Decode(&struct{}{}); err != io.EOF {
			return errInvalidScalar
		}

		decoded, err := decodeScalar(frame.Scalar)
		if err != nil {
			return err
		}

		next = decoded

	case '"':
		var text string
		if err := json.Unmarshal(data, &text); err != nil {
			return err
		}

		if !validString(text) {
			return errInvalidScalar
		}

		next = String(text)

	case 't', 'f':
		if string(data) == "true" {
			next = Bool(true)
		} else if string(data) == "false" {
			next = Bool(false)
		} else {
			return errInvalidScalar
		}

	default:
		n, err := parseCanonicalInt(data)
		if err != nil {
			return err
		}

		next = Int(n)
	}

	*s = next

	return nil
}

// Input holds named typed scalar arguments for one Emit or Read call.
// Input implements both EmitOption and ReadOption.
type Input map[string]Scalar

// applyEmit attaches in to an Emit call, rejecting duplicate Input options.
func (in Input) applyEmit(cfg *emitCall) error {
	if cfg.hasInput {
		return emitError(ReasonInvalidInput, OutcomeRefused, "multiple Input values supplied")
	}

	cfg.hasInput = true
	cfg.input = in

	return nil
}

// applyRead attaches in to a Read call, rejecting duplicate Input options.
func (in Input) applyRead(cfg *readCall) error {
	if cfg.hasInput {
		return newError("read", ReasonInvalidInput, "multiple Input values supplied")
	}

	cfg.hasInput = true
	cfg.input = in

	return nil
}

var (
	wireTag = [...]byte{
		KindBool:     1,
		KindInt:      2,
		KindString:   3,
		KindDecimal:  4,
		KindAmount:   5,
		KindTime:     6,
		KindDuration: 7,
	}
	wireKind = [...]Kind{
		1: KindBool,
		2: KindInt,
		3: KindString,
		4: KindDecimal,
		5: KindAmount,
		6: KindTime,
		7: KindDuration,
	}
	errInvalidScalar = errors.New("puls: invalid scalar value")
)

// validCode reports whether c is a canonical lowercase snake_case Puls code
// (1..64 bytes, starting with a-z, not "true" or "false").
func validCode(c string) bool {
	if len(c) == 0 ||
		len(c) > maxCodeLength ||
		c == "true" ||
		c == "false" {
		return false
	}

	for i := range len(c) {
		ch := c[i]
		if (ch >= 'a' && ch <= 'z') ||
			(i > 0 && ch >= '0' && ch <= '9') ||
			(i > 0 && ch == '_') {
			continue
		}

		return false
	}

	return true
}

// validUnit reports whether u is a canonical uppercase ASCII Amount unit (1..32 bytes).
func validUnit(u string) bool {
	if len(u) == 0 || len(u) > maxUnitLength {
		return false
	}

	for i := range len(u) {
		if u[i] < 'A' || u[i] > 'Z' {
			return false
		}
	}

	return true
}

// validString reports whether s is valid UTF-8 within the 4,096-byte scalar limit.
func validString(s string) bool {
	return len(s) <= maxStringBytes && utf8.ValidString(s)
}

// wireSize returns the canonical V1 frame size for an admitted text length.
func wireSize(textLen int) int {
	if textLen < 128 {
		return 17 + textLen
	}

	return 18 + textLen
}

// validateScalar checks s against Puls's exact V1 scalar constraints.
func validateScalar(s Scalar) error {
	switch s.kind {
	case KindBool, KindInt, KindDuration:
		return nil

	case KindString:
		if !validString(s.text) {
			return errInvalidScalar
		}

		return nil

	case KindDecimal:
		if s.scale > maxScale {
			return errInvalidScalar
		}

		return nil

	case KindAmount:
		if s.num < 0 ||
			s.scale > maxScale ||
			!validUnit(s.text) {
			return errInvalidScalar
		}

		return nil

	case KindTime:
		if s.nsec >= invalidTimeNsec {
			return errInvalidScalar
		}

		return nil

	default:
		return errInvalidScalar
	}
}

// encodeScalar appends s in Puls's canonical V1 binary scalar layout without
// modifying dst on validation failure.
func encodeScalar(dst []byte, s Scalar) ([]byte, error) {
	if err := validateScalar(s); err != nil {
		return dst, err
	}

	textLen := len(s.text)
	dst = slices.Grow(dst, wireSize(textLen))
	dst = append(dst, scalarBinaryVersion, 0, wireTag[s.kind], s.scale)
	dst = binary.BigEndian.AppendUint64(dst, uint64(s.num))
	dst = binary.BigEndian.AppendUint32(dst, s.nsec)
	dst = binary.AppendUvarint(dst, uint64(textLen))

	return append(dst, s.text...), nil
}

// decodeScalar strictly validates and decodes one canonical V1 binary scalar frame.
func decodeScalar(raw []byte) (Scalar, error) {
	if len(raw) < 17 ||
		len(raw) > maxBinaryBytes ||
		raw[0] != scalarBinaryVersion ||
		raw[1] != 0 ||
		int(raw[2]) >= len(wireKind) {
		return Scalar{}, errInvalidScalar
	}

	kind := wireKind[raw[2]]
	if kind == KindInvalid {
		return Scalar{}, errInvalidScalar
	}

	textLen, n := binary.Uvarint(raw[16:])
	if n <= 0 ||
		textLen != uint64(len(raw)-16-n) ||
		wireSize(int(textLen)) != len(raw) {
		return Scalar{}, errInvalidScalar
	}

	scale := raw[3]
	num := int64(binary.BigEndian.Uint64(raw[4:12]))
	nsec := binary.BigEndian.Uint32(raw[12:16])
	textBytes := raw[16+n:]

	switch kind {
	case KindBool:
		if (num != 0 && num != 1) ||
			scale != 0 ||
			nsec != 0 ||
			textLen != 0 {
			return Scalar{}, errInvalidScalar
		}

		return Scalar{
			kind: KindBool,
			num:  num,
		}, nil

	case KindInt, KindDuration:
		if scale != 0 ||
			nsec != 0 ||
			textLen != 0 {
			return Scalar{}, errInvalidScalar
		}

		return Scalar{
			kind: kind,
			num:  num,
		}, nil

	case KindString:
		if num != 0 ||
			scale != 0 ||
			nsec != 0 ||
			!utf8.Valid(textBytes) {
			return Scalar{}, errInvalidScalar
		}

		return Scalar{
			kind: KindString,
			text: string(textBytes),
		}, nil

	case KindDecimal:
		if scale > maxScale ||
			nsec != 0 ||
			textLen != 0 {
			return Scalar{}, errInvalidScalar
		}

		return Scalar{
			kind:  KindDecimal,
			scale: scale,
			num:   num,
		}, nil

	case KindAmount:
		text := string(textBytes)
		if num < 0 ||
			scale > maxScale ||
			nsec != 0 ||
			!validUnit(text) {
			return Scalar{}, errInvalidScalar
		}

		return Scalar{
			kind:  KindAmount,
			scale: scale,
			num:   num,
			text:  text,
		}, nil

	case KindTime:
		if num < minTimeSeconds ||
			num > maxTimeSeconds ||
			nsec >= invalidTimeNsec ||
			scale != 0 ||
			textLen != 0 {
			return Scalar{}, errInvalidScalar
		}

		return Scalar{
			kind: KindTime,
			num:  num,
			nsec: nsec,
		}, nil

	default:
		return Scalar{}, errInvalidScalar
	}
}

// encodePackedInputInto validates and encodes input into Puls's flat packed_input
// wire frame directly inside dst.
func encodePackedInputInto(dst []byte, input Input) ([]byte, error) {
	if len(input) > maxInputFields {
		return dst, errInvalidScalar
	}

	if len(input) == 0 {
		return dst, nil
	}

	dst = binary.AppendUvarint(dst, uint64(len(input)))
	var valBuf [64]byte
	for k, v := range input {
		if !validCode(k) {
			return dst, errInvalidScalar
		}

		encoded, err := encodeScalar(valBuf[:0], v)
		if err != nil {
			return dst, err
		}

		dst = binary.AppendUvarint(dst, uint64(len(k)))
		dst = append(dst, k...)
		dst = binary.AppendUvarint(dst, uint64(len(encoded)))
		dst = append(dst, encoded...)
	}

	return dst, nil
}

// encodeMapInput validates and encodes input into a slab-backed wire map for Query.
func encodeMapInput(input Input) (map[string][]byte, error) {
	if len(input) > maxInputFields {
		return nil, errInvalidScalar
	}

	if len(input) == 0 {
		return nil, nil
	}

	raw := make(map[string][]byte, len(input))
	slab := make([]byte, 0, len(input)*24)
	for k, v := range input {
		if !validCode(k) {
			return nil, errInvalidScalar
		}

		start := len(slab)
		var err error
		slab, err = encodeScalar(slab, v)
		if err != nil {
			return nil, err
		}

		raw[k] = slab[start:len(slab):len(slab)]
	}

	return raw, nil
}

// decodePackedView decodes a flat packed_values frame into an owned scalar map,
// rejecting duplicate keys, invalid names, excessive field counts, or trailing bytes.
func decodePackedView(raw []byte) (map[string]Scalar, error) {
	if len(raw) == 0 {
		return map[string]Scalar{}, nil
	}

	count, n := binary.Uvarint(raw)
	if n <= 0 || count > maxInputFields {
		return nil, errInvalidScalar
	}

	values := make(map[string]Scalar, count)
	off := n
	for range count {
		klen, kn := binary.Uvarint(raw[off:])
		if kn <= 0 {
			return nil, errInvalidScalar
		}

		off += kn
		if klen > uint64(len(raw)-off) {
			return nil, errInvalidScalar
		}

		key := string(raw[off : off+int(klen)])
		off += int(klen)
		if !validCode(key) {
			return nil, errInvalidScalar
		}

		if _, dup := values[key]; dup {
			return nil, errInvalidScalar
		}

		vlen, vn := binary.Uvarint(raw[off:])
		if vn <= 0 {
			return nil, errInvalidScalar
		}

		off += vn
		if vlen > uint64(len(raw)-off) {
			return nil, errInvalidScalar
		}

		val, err := decodeScalar(raw[off : off+int(vlen)])
		if err != nil {
			return nil, err
		}

		off += int(vlen)
		values[key] = val
	}

	if off != len(raw) {
		return nil, errInvalidScalar
	}

	return values, nil
}

// decodeMapView decodes a protobuf values map into an owned scalar map.
func decodeMapView(raw map[string][]byte) (map[string]Scalar, error) {
	if len(raw) > maxInputFields {
		return nil, errInvalidScalar
	}

	values := make(map[string]Scalar, len(raw))
	for k, b := range raw {
		if !validCode(k) {
			return nil, errInvalidScalar
		}

		val, err := decodeScalar(b)
		if err != nil {
			return nil, err
		}

		values[k] = val
	}

	return values, nil
}

// parseCanonicalInt parses a strict JSON base-10 signed 64-bit integer without
// leading "+", leading zeros on multi-digit integers, decimals, or exponents.
func parseCanonicalInt(raw []byte) (int64, error) {
	if len(raw) == 0 {
		return 0, errInvalidScalar
	}

	digits := raw
	if digits[0] == '-' {
		digits = digits[1:]
	}

	if len(digits) == 0 || (len(digits) > 1 && digits[0] == '0') {
		return 0, errInvalidScalar
	}

	for _, c := range digits {
		if c < '0' || c > '9' {
			return 0, errInvalidScalar
		}
	}

	return strconv.ParseInt(string(raw), 10, 64)
}

// formatScaled formats coeff * 10^-scale as an exact base-10 string.
func formatScaled(coeff int64, scale uint8) string {
	if scale == 0 {
		return strconv.FormatInt(coeff, 10)
	}

	neg := coeff < 0
	var mag uint64
	if neg {
		mag = uint64(-(coeff + 1)) + 1
	} else {
		mag = uint64(coeff)
	}

	digits := strconv.FormatUint(mag, 10)
	s := int(scale)
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}

	if len(digits) <= s {
		b.WriteString("0.")
		for range s - len(digits) {
			b.WriteByte('0')
		}

		b.WriteString(digits)

		return b.String()
	}

	split := len(digits) - s
	b.WriteString(digits[:split])
	b.WriteByte('.')
	b.WriteString(digits[split:])

	return b.String()
}
