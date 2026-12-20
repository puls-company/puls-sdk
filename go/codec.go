package puls

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"
)

type fieldKind uint8

const (
	fieldBool fieldKind = iota + 1
	fieldInt
	fieldString
	fieldDecimal
	fieldAmount
	fieldTime
	fieldDuration
	fieldScalar
)

var (
	typeDecimalValue = reflect.TypeOf(DecimalValue{})
	typeAmountValue  = reflect.TypeOf(AmountValue{})
	typeTime         = reflect.TypeOf(time.Time{})
	typeDuration     = reflect.TypeOf(time.Duration(0))
	typeScalar       = reflect.TypeOf(Scalar{})

	structPlanCache sync.Map // map[reflect.Type]structPlan
)

type structField struct {
	name    string
	index   []int
	kind    fieldKind
	pointer bool
}

type structPlan struct {
	fields []structField
	err    error
}

// Decode populates the struct pointed to by dst from v using exact Puls scalar
// kinds with no implicit coercion. Supported field types are bool, int64,
// string, DecimalValue, AmountValue, time.Time, time.Duration, Scalar, and
// pointer variants (*T) for optional fields. Missing View fields leave the
// corresponding struct field unchanged, and extra View fields are ignored.
//
// Fields are matched by their `puls:"field_name"` tag (`puls:"-"` skips a
// field). Exported fields without a `puls` tag must themselves be valid Puls
// codes. Scale and Unit are preserved verbatim.
func (v View) Decode(dst any) error {
	elem, err := structValue(dst, false)
	if err != nil {
		return newError("decode", ReasonInvalidInput, err.Error())
	}

	plan := cachedStructPlan(elem.Type())
	if plan.err != nil {
		return newError("decode", ReasonInvalidInput, plan.err.Error())
	}

	for _, f := range plan.fields {
		scalar, ok := v.values[f.name]
		if !ok {
			continue
		}

		if err := assignField(elem.FieldByIndex(f.index), f, scalar); err != nil {
			return err
		}
	}

	return nil
}

// assignField decodes scalar into dst according to f, returning a typed
// ReasonInvalidInput error on kind mismatch.
func assignField(dst reflect.Value, f structField, scalar Scalar) error {
	target := dst
	if f.pointer {
		if dst.IsNil() {
			dst.Set(reflect.New(dst.Type().Elem()))
		}

		target = dst.Elem()
	}

	var want Kind
	var ok bool
	switch f.kind {
	case fieldBool:
		want = KindBool
		v, matched := scalar.Bool()
		ok = setTyped(target, v, matched)

	case fieldInt:
		want = KindInt
		v, matched := scalar.Int()
		ok = setTyped(target, v, matched)

	case fieldString:
		want = KindString
		v, matched := scalar.Text()
		ok = setTyped(target, v, matched)

	case fieldDecimal:
		want = KindDecimal
		v, matched := scalar.Decimal()
		ok = setTyped(target, v, matched)

	case fieldAmount:
		want = KindAmount
		v, matched := scalar.Amount()
		ok = setTyped(target, v, matched)

	case fieldTime:
		want = KindTime
		v, matched := scalar.Time()
		ok = setTyped(target, v, matched)

	case fieldDuration:
		want = KindDuration
		v, matched := scalar.Duration()
		ok = setTyped(target, v, matched)

	case fieldScalar:
		ok = setTyped(target, scalar, true)
	}

	if !ok {
		return newError("decode", ReasonInvalidInput,
			fmt.Sprintf("field %q: expected %s, got %s", f.name, want, scalar.Kind()),
		)
	}

	return nil
}

// setTyped assigns val to target when ok is true, returning ok unchanged.
func setTyped[T any](target reflect.Value, val T, ok bool) bool {
	if !ok {
		return false
	}

	target.Set(reflect.ValueOf(val))

	return true
}

// EncodeInput converts a struct (or non-nil pointer to a struct) into a
// validated Input using exact Puls scalar kinds with no implicit coercion.
// Supported field types are bool, int64, string, DecimalValue, AmountValue,
// time.Time, time.Duration, Scalar, and pointer variants (*T); nil pointers
// are omitted.
//
// Fields are named by their `puls:"field_name"` tag (`puls:"-"` skips a field).
// Scale and Unit are preserved verbatim.
func EncodeInput(src any) (Input, error) {
	rv, err := structValue(src, true)
	if err != nil {
		return nil, newError("encode", ReasonInvalidInput, err.Error())
	}

	plan := cachedStructPlan(rv.Type())
	if plan.err != nil {
		return nil, newError("encode", ReasonInvalidInput, plan.err.Error())
	}

	out := make(Input, len(plan.fields))
	for _, f := range plan.fields {
		fv := rv.FieldByIndex(f.index)
		if f.pointer {
			if fv.IsNil() {
				continue
			}

			fv = fv.Elem()
		}

		scalar := extractScalar(f.kind, fv)
		if err := validateScalar(scalar); err != nil {
			return nil, newError("encode", ReasonInvalidInput,
				fmt.Sprintf("field %q: %v", f.name,
					err,
				),
			)
		}

		out[f.name] = scalar
	}

	if len(out) > maxInputFields {
		return nil, newError("encode", ReasonInvalidInput,
			fmt.Sprintf("too many input fields: %d > %d",
				len(
					out,
				),
				maxInputFields,
			),
		)
	}

	return out, nil
}

// extractScalar converts a non-nil struct field value of kind k into a Scalar.
func extractScalar(k fieldKind, fv reflect.Value) Scalar {
	switch k {
	case fieldBool:
		return Bool(fv.Bool())

	case fieldInt:
		return Int(fv.Int())

	case fieldString:
		return String(fv.String())

	case fieldDecimal:
		d := fv.Interface().(DecimalValue)

		return Decimal(d.Coeff, d.Scale)

	case fieldAmount:
		a := fv.Interface().(AmountValue)

		return Amount(a.Coeff, a.Scale, a.Unit)

	case fieldTime:
		return Time(fv.Interface().(time.Time))

	case fieldDuration:
		return Duration(time.Duration(fv.Int()))

	case fieldScalar:
		return fv.Interface().(Scalar)

	default:
		return Scalar{}
	}
}

// structValue validates and unwraps v to an addressable struct Value (when
// allowValue is false) or a struct Value (when allowValue is true).
func structValue(v any, allowValue bool) (reflect.Value, error) {
	if v == nil {
		return reflect.Value{}, errors.New(structTargetMessage(allowValue))
	}

	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return reflect.Value{}, errors.New(structTargetMessage(allowValue))
		}

		rv = rv.Elem()
	} else if !allowValue {
		return reflect.Value{}, errors.New(structTargetMessage(allowValue))
	}

	if rv.Kind() != reflect.Struct {
		return reflect.Value{}, errors.New(structTargetMessage(allowValue))
	}

	return rv, nil
}

// structTargetMessage returns the validation message matching allowValue.
func structTargetMessage(allowValue bool) string {
	if allowValue {
		return "source must be a struct or non-nil pointer to a struct"
	}

	return "destination must be a non-nil pointer to a struct"
}

// planBuilder accumulates validated struct fields while flattening embedded
// value structs without passing map/slice accumulators through recursive calls.
type planBuilder struct {
	seen   map[string]struct{}
	fields []structField
}

// cachedStructPlan returns the cached field plan for t, compiling it once.
func cachedStructPlan(t reflect.Type) structPlan {
	if cached, ok := structPlanCache.Load(t); ok {
		return cached.(structPlan)
	}

	plan := compileStructPlan(t)
	structPlanCache.Store(t, plan)

	return plan
}

// compileStructPlan inspects exported fields of t (flattening embedded value
// structs) and validates tags, uniqueness, and exact Puls scalar field types.
func compileStructPlan(t reflect.Type) structPlan {
	b := planBuilder{seen: make(map[string]struct{}, t.NumField())}
	if err := b.collect(t, nil); err != nil {
		return structPlan{err: err}
	}

	return structPlan{fields: b.fields}
}

// collect walks t recursively for embedded value structs and appends
// validated field descriptors to b.fields.
func (b *planBuilder) collect(t reflect.Type, prefix []int) error {
	for i := range t.NumField() {
		rf := t.Field(i)
		index := make([]int, len(prefix)+1)
		copy(index, prefix)
		index[len(prefix)] = i

		tag := rf.Tag.Get("puls")
		if tag == "-" {
			continue
		}

		// Flatten anonymous value structs without an explicit tag.
		if embeddedStruct(rf, tag) {
			if err := b.collect(rf.Type, index); err != nil {
				return err
			}

			continue
		}

		if !rf.IsExported() {
			continue
		}

		name := fieldTagName(rf.Name, tag)
		if !validCode(name) {
			return fmt.Errorf("field %q has invalid puls tag %q (expected valid Puls code)",
				rf.Name, name,
			)
		}

		if _, dup := b.seen[name]; dup {
			return fmt.Errorf("duplicate puls field %q on struct %s", name, t.Name())
		}

		kind, isPtr, err := classifyFieldType(rf.Type)
		if err != nil {
			return fmt.Errorf("field %q: %w", rf.Name, err)
		}

		b.seen[name] = struct{}{}
		b.fields = append(b.fields,
			structField{
				name:    name,
				index:   index,
				kind:    kind,
				pointer: isPtr,
			},
		)
	}

	return nil
}

// embeddedStruct reports whether rf is an untagged anonymous struct that
// should be flattened rather than treated as a scalar value type.
func embeddedStruct(rf reflect.StructField, tag string) bool {
	return rf.Anonymous && tag == "" && rf.Type.Kind() == reflect.Struct &&
		rf.Type != typeDecimalValue && rf.Type != typeAmountValue &&
		rf.Type != typeTime && rf.Type != typeScalar
}

// fieldTagName extracts the Puls field code from tag, falling back to fallback.
func fieldTagName(fallback, tag string) string {
	if tag == "" {
		return fallback
	}

	if before, _, ok := strings.Cut(tag, ","); ok {
		return before
	}

	return tag
}

// classifyFieldType maps t to a supported Puls scalar fieldKind without coercion.
func classifyFieldType(t reflect.Type) (fieldKind, bool, error) {
	isPtr := false
	if t.Kind() == reflect.Pointer {
		isPtr = true
		t = t.Elem()
	}

	switch t {
	case typeDecimalValue:
		return fieldDecimal, isPtr, nil

	case typeAmountValue:
		return fieldAmount, isPtr, nil

	case typeTime:
		return fieldTime, isPtr, nil

	case typeDuration:
		return fieldDuration, isPtr, nil

	case typeScalar:
		return fieldScalar, isPtr, nil
	}

	switch t.Kind() {
	case reflect.Bool:
		return fieldBool, isPtr, nil

	case reflect.Int64:
		return fieldInt, isPtr, nil

	case reflect.String:
		return fieldString, isPtr, nil

	default:
		return 0, false, errors.New("unsupported type " + t.String())
	}
}
