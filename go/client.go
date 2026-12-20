// Package puls provides the Go SDK for Puls Computer's Emit and Read decision RPCs.
// Callers connect once with Connect (or wrap an existing gRPC channel with New),
// derive lightweight per-subject handles with Conn.Subject, and invoke Emit and
// Read with caller-owned Scalar values.
package puls

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"maps"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/puls-company/puls-sdk/go/internal/gate"
	"github.com/puls-company/puls-sdk/go/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// callAuth owns authorization header handling for one Conn and its batcher.
// Connect-owned channels use gRPC PerRPCCredentials (perRPC == true) and strip
// ambient caller authorization headers so duplicate headers are never sent.
type callAuth struct {
	defaultHeader string
	perRPC        bool
}

// outgoingMetadataValues returns the values stored under key in ctx's outgoing
// gRPC metadata without allocating when no outgoing metadata is attached.
func outgoingMetadataValues(ctx context.Context, key string) []string {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		return nil
	}

	return md.Get(key)
}

// apply prepares outgoing authorization metadata on ctx for one unary RPC.
func (a callAuth) apply(ctx context.Context) context.Context {
	if a.perRPC {
		if len(outgoingMetadataValues(ctx, "authorization")) == 0 {
			return ctx
		}

		md, ok := metadata.FromOutgoingContext(ctx)
		if !ok {
			return ctx
		}

		cloned := md.Copy()
		delete(cloned, "authorization")

		return metadata.NewOutgoingContext(ctx, cloned)
	}

	if a.defaultHeader == "" || len(outgoingMetadataValues(ctx, "authorization")) > 0 {
		return ctx
	}

	return metadata.AppendToOutgoingContext(ctx, "authorization", a.defaultHeader)
}

// batchHeaders extracts optional per-call authorization and traceparent headers
// from ctx in a single lookup (zero allocations when no outgoing metadata exists).
func (a callAuth) batchHeaders(ctx context.Context) (authKey, traceparent string) {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok || len(md) == 0 {
		if !a.perRPC {
			authKey = a.defaultHeader
		}

		return authKey, ""
	}

	if !a.perRPC {
		if vals := md.Get("authorization"); len(vals) == 1 {
			authKey = vals[0]
		} else if len(vals) == 0 {
			authKey = a.defaultHeader
		}
	}

	if vals := md.Get("traceparent"); len(vals) == 1 {
		traceparent = vals[0]
	}

	return authKey, traceparent
}

// Conn owns one or more authenticated connections (or wraps caller-owned
// channels) shared safely across concurrent Subject handles.
type Conn struct {
	rpc       proto.SubjectsClient
	rpcs      []proto.SubjectsClient
	owned     []*grpc.ClientConn
	auth      callAuth
	permits   *gate.Limiter
	batcher   *emitBatcher
	idPrefix  string
	idSeq     atomic.Uint64
	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

// Subject returns a lightweight handle bound to one subject ID. It performs no
// network call or server registration and is safe for concurrent use.
func (c *Conn) Subject(id string) *Subject {
	return &Subject{
		conn: c,
		id:   id,
	}
}

// Close marks the connection closed, refuses any unsent queued Emits, stops
// pooled idle EmitStreams and shard timers, and—when Conn was created via
// Connect—closes the underlying gRPC connection. Safe to call more than once.
func (c *Conn) Close() error {
	if c == nil {
		return nil
	}

	c.closeOnce.Do(
		func() {
			c.closed.Store(true)
			if c.batcher != nil {
				c.batcher.close()
			}

			var errs []error
			for _, cc := range c.owned {
				if err := cc.Close(); err != nil {
					errs = append(errs, err)
				}
			}

			c.closeErr = errors.Join(errs...)
		},
	)

	return c.closeErr
}

// rpcFor selects the connection client aligned to subject's shard.
func (c *Conn) rpcFor(subject string) proto.SubjectsClient {
	if len(c.rpcs) <= 1 {
		return c.rpc
	}

	return c.rpcs[subjectShard(subject)%len(c.rpcs)]
}

// nextID generates a fresh valid Puls code retry ID without lock contention.
func (c *Conn) nextID() string {
	var buf [48]byte
	b := append(buf[:0], c.idPrefix...)
	b = strconv.AppendUint(b, c.idSeq.Add(1), 16)

	return string(b)
}

// Position identifies an accepted or applied turn on one subject's partition.
type Position struct {
	Subject  string `json:"subject"`
	Sequence uint64 `json:"sequence"`
}

// Valid reports whether p names a valid subject and a nonzero partition sequence.
func (p Position) Valid() bool {
	return validCode(p.Subject) && p.Sequence > 0
}

// View holds the detached flat-map result of a named View evaluation together
// with the subject position at which it was observed.
type View struct {
	values  map[string]Scalar
	applied Position
}

// Applied returns the subject position at which this View was evaluated.
// Sequence is 0 when the subject has never applied an Event.
func (v View) Applied() Position {
	return v.applied
}

// Len returns the number of fields returned by the View.
func (v View) Len() int {
	return len(v.values)
}

// Get returns the Scalar for field name when present.
func (v View) Get(name string) (Scalar, bool) {
	s, ok := v.values[name]

	return s, ok
}

// Bool returns the Boolean value of field name, or false when absent or a different kind.
func (v View) Bool(name string) (bool, bool) {
	return v.values[name].Bool()
}

// Int returns the int64 value of field name, or false when absent or a different kind.
func (v View) Int(name string) (int64, bool) {
	return v.values[name].Int()
}

// String returns the UTF-8 string value of field name, or false when absent or a different kind.
func (v View) String(name string) (string, bool) {
	return v.values[name].Text()
}

// Decimal returns the exact Decimal value of field name, or false when absent or a different kind.
func (v View) Decimal(name string) (DecimalValue, bool) {
	return v.values[name].Decimal()
}

// Amount returns the exact Amount value of field name, or false when absent or a different kind.
func (v View) Amount(name string) (AmountValue, bool) {
	return v.values[name].Amount()
}

// Time returns the UTC Time value of field name, or false when absent or a different kind.
func (v View) Time(name string) (time.Time, bool) {
	return v.values[name].Time()
}

// Duration returns the Duration value of field name, or false when absent or a different kind.
func (v View) Duration(name string) (time.Duration, bool) {
	return v.values[name].Duration()
}

// Values returns a detached copy of all fields in v.
func (v View) Values() map[string]Scalar {
	if len(v.values) == 0 {
		return map[string]Scalar{}
	}

	return maps.Clone(v.values)
}

// Fields iterates over every name and Scalar returned by the View.
func (v View) Fields() iter.Seq2[string, Scalar] {
	return func(yield func(string, Scalar) bool) {
		for k, val := range v.values {
			if !yield(k, val) {
				return
			}
		}
	}
}

// MarshalJSON encodes the View's fields and applied position losslessly.
func (v View) MarshalJSON() ([]byte, error) {
	vals := v.values
	if vals == nil {
		vals = map[string]Scalar{}
	}

	return json.Marshal(
		struct {
			Values  map[string]Scalar `json:"values"`
			Applied Position          `json:"applied"`
		}{
			Values:  vals,
			Applied: v.applied,
		},
	)
}

// EmitOption configures one Subject.Emit call. Input and ID implement EmitOption.
type EmitOption interface {
	applyEmit(*emitCall) error
}

// ReadOption configures one Subject.Read call. Input and After implement ReadOption.
type ReadOption interface {
	applyRead(*readCall) error
}

type emitCall struct {
	input    Input
	hasInput bool
	id       string
	hasID    bool
}

type readCall struct {
	input    Input
	hasInput bool
	after    Position
	hasAfter bool
}

type idOption string

// ID supplies an explicit retry deduplication key for Subject.Emit. The key
// must be a valid Puls code (lowercase ASCII letters, digits, underscores,
// starting with a letter, at most 64 bytes). Retry an Unknown Emit with the
// same ID and identical input within the server's 2-minute deduplication window.
func ID(key string) EmitOption {
	return idOption(key)
}

// applyEmit sets the explicit retry ID on an Emit call, rejecting duplicates.
func (o idOption) applyEmit(cfg *emitCall) error {
	if cfg.hasID {
		return emitError(ReasonInvalidInput, OutcomeRefused, "multiple ID options supplied")
	}

	if !validCode(string(o)) {
		return emitError(ReasonInvalidInput, OutcomeRefused, "invalid event retry ID")
	}

	cfg.hasID = true
	cfg.id = string(o)

	return nil
}

type afterOption Position

// After fences Subject.Read to wait until the subject has applied at least pos.
func After(pos Position) ReadOption {
	return afterOption(pos)
}

// applyRead attaches a visibility fence to a Read call, rejecting duplicates.
func (o afterOption) applyRead(cfg *readCall) error {
	if cfg.hasAfter {
		return newError("read", ReasonInvalidInput, "multiple After options supplied")
	}

	cfg.hasAfter = true
	cfg.after = Position(o)

	return nil
}

// Subject is a lightweight handle binding Emit and Read calls to one subject ID.
// It is not a goroutine or server-side session and is safe for concurrent use.
type Subject struct {
	conn *Conn
	id   string
}

// ID returns the subject identifier bound to s, or "" when s is nil.
func (s *Subject) ID() string {
	if s == nil {
		return ""
	}

	return s.id
}

// Emit admits one Event for the subject and returns its accepted Position.
// Concurrent Emit calls transparently coalesce into EmitStream/EmitBatch RPCs
// while preserving exact per-caller confirmation or error classification.
//
// Pass at most one Input and optionally an explicit retry key via ID(...).
// When ID is omitted, Emit generates a fresh valid retry key automatically.
// Never blindly retry an Unknown error without reusing the same ID and input.
func (s *Subject) Emit(ctx context.Context, event string, opts ...EmitOption) (Position, error) {
	if s == nil ||
		s.conn == nil ||
		s.conn.rpc == nil {
		return Position{}, emitError(ReasonInvalidInput, OutcomeRefused,
			"nil subject or connection",
		)
	}

	if ctx == nil {
		return Position{}, emitError(ReasonInvalidInput, OutcomeRefused, "context is required")
	}

	if !validCode(s.id) {
		return Position{}, emitError(ReasonInvalidInput, OutcomeRefused, "invalid subject ID")
	}

	if !validCode(event) {
		return Position{}, emitError(ReasonInvalidInput, OutcomeRefused, "invalid event code")
	}

	var (
		hasInput bool
		input    Input
		hasID    bool
		callID   string
	)
	for _, opt := range opts {
		if opt == nil {
			continue
		}

		switch v := opt.(type) {
		case Input:
			if hasInput {
				return Position{}, emitError(ReasonInvalidInput, OutcomeRefused,
					"multiple Input options supplied",
				)
			}

			hasInput = true
			input = v

		case idOption:
			if hasID {
				return Position{}, emitError(ReasonInvalidInput, OutcomeRefused,
					"multiple ID options supplied",
				)
			}

			if !validCode(string(v)) {
				return Position{}, emitError(ReasonInvalidInput, OutcomeRefused,
					"invalid event retry ID",
				)
			}

			hasID = true
			callID = string(v)

		default:
			ext := emitCall{
				input:    input,
				hasInput: hasInput,
				id:       callID,
				hasID:    hasID,
			}
			if err := opt.applyEmit(&ext); err != nil {
				return Position{}, err
			}

			input = ext.input
			hasInput = ext.hasInput
			callID = ext.id
			hasID = ext.hasID
		}
	}

	// Validate and serialize input synchronously into a pooled pendingEmit buffer
	// before taking a permit so invalid inputs fail immediately without escaping
	// a stack buffer or copying packed bytes again inside the batcher.
	item := pendingEmitPool.Get()
	packed, err := encodePackedInputInto(item.packedBuf[:0], input)
	if err != nil {
		pendingEmitPool.Put(item)

		return Position{}, emitError(ReasonInvalidInput, OutcomeRefused, "invalid event input")
	}

	if s.conn.closed.Load() {
		pendingEmitPool.Put(item)

		return Position{}, emitError(ReasonUnavailable, OutcomeRefused, "connection closed")
	}

	if err := ctx.Err(); err != nil {
		pendingEmitPool.Put(item)

		return Position{}, contextError("emit", err, OutcomeRefused)
	}

	if s.conn.permits != nil {
		if err := s.conn.permits.Acquire(ctx); err != nil {
			pendingEmitPool.Put(item)

			return Position{}, contextError("emit", err, OutcomeRefused)
		}

		defer s.conn.permits.Release()
	}

	if s.conn.closed.Load() {
		pendingEmitPool.Put(item)

		return Position{}, emitError(ReasonUnavailable, OutcomeRefused, "connection closed")
	}

	if err := ctx.Err(); err != nil {
		pendingEmitPool.Put(item)

		return Position{}, contextError("emit", err, OutcomeRefused)
	}

	id := callID
	if !hasID {
		id = s.conn.nextID()
	}

	req := emitRequest{
		subject: s.id,
		event:   event,
		id:      id,
		packed:  packed,
	}
	if s.conn.batcher != nil {
		return s.conn.batcher.emitItem(ctx, item, req)
	}

	pos, err := sendUnaryEmit(s.conn.auth.apply(ctx), s.conn.rpcFor(s.id), req)
	pendingEmitPool.Put(item)

	return pos, err
}

// Read evaluates a named View against an applied snapshot of the subject.
// Pass at most one Input and optionally a read-your-writes fence via After(pos).
func (s *Subject) Read(ctx context.Context, name string, opts ...ReadOption) (View, error) {
	if s == nil ||
		s.conn == nil ||
		s.conn.rpc == nil {
		return View{}, newError("read", ReasonInvalidInput, "nil subject or connection")
	}

	if ctx == nil {
		return View{}, newError("read", ReasonInvalidInput, "context is required")
	}

	if !validCode(s.id) {
		return View{}, newError("read", ReasonInvalidInput, "invalid subject ID")
	}

	if !validCode(name) {
		return View{}, newError("read", ReasonInvalidInput, "invalid view code")
	}

	var call readCall
	for _, opt := range opts {
		if opt == nil {
			continue
		}

		if err := opt.applyRead(&call); err != nil {
			return View{}, err
		}
	}

	if call.hasAfter && (!call.after.Valid() || call.after.Subject != s.id) {
		return View{}, newError("read", ReasonInvalidInput, "invalid read fence for subject")
	}

	if s.conn.closed.Load() {
		return View{}, newError("read", ReasonUnavailable, "connection closed")
	}

	if err := ctx.Err(); err != nil {
		return View{}, contextError("read", err, OutcomeNone)
	}

	input, err := encodeMapInput(call.input)
	if err != nil {
		return View{}, newError("read", ReasonInvalidInput, "invalid view input")
	}

	req := &proto.ReadRequest{
		Subject: s.id,
		Code:    name,
		Input:   input,
	}
	if call.hasAfter {
		req.After = &proto.Position{
			Subject:  call.after.Subject,
			Sequence: call.after.Sequence,
		}
	}

	wire, err := s.conn.rpcFor(s.id).Read(s.conn.auth.apply(ctx), req)
	if err != nil {
		return View{}, classifyRPCError(ctx, "read", err)
	}

	return decodeView(s.id, call.after, wire)
}

// sendUnaryEmit transmits one pre-encoded unary Emit RPC and validates its reply.
func sendUnaryEmit(ctx context.Context, rpc proto.SubjectsClient, req emitRequest) (Position, error) {
	wire, err := rpc.Emit(ctx,
		&proto.Event{
			Subject:     req.subject,
			Id:          req.id,
			Code:        req.event,
			PackedInput: req.packed,
		},
	)
	if err != nil {
		return Position{}, classifyRPCError(ctx, "emit", err)
	}

	return validateEmitPosition(req.subject, wire)
}

// validateEmitPosition verifies that an admitted wire Position belongs to subject
// and carries a nonzero sequence, classifying malformed replies as Unknown.
func validateEmitPosition(subject string, wire *proto.Position) (Position, error) {
	if wire == nil ||
		wire.Subject != subject ||
		wire.Sequence == 0 {
		return Position{}, emitError(ReasonProtocol, OutcomeUnknown, "invalid emit position")
	}

	return Position{
		Subject:  wire.Subject,
		Sequence: wire.Sequence,
	}, nil
}

// decodeView validates wire's applied position and every returned scalar before
// returning a detached View.
func decodeView(subject string, after Position, wire *proto.View) (View, error) {
	if wire == nil ||
		wire.Applied == nil ||
		wire.Applied.Subject != subject {
		return View{}, newError("read", ReasonProtocol, "missing or mismatched applied position")
	}

	if after.Sequence > 0 && wire.Applied.Sequence < after.Sequence {
		return View{}, newError("read", ReasonProtocol, "applied position precedes requested fence")
	}

	packed := wire.GetPackedValues()
	raw := wire.GetValues()
	if len(packed) > 0 && len(raw) > 0 {
		return View{}, newError("read", ReasonProtocol, "ambiguous view response encoding")
	}

	var (
		values map[string]Scalar
		err    error
	)
	if len(packed) > 0 {
		values, err = decodePackedView(packed)
	} else if len(raw) > 0 {
		values, err = decodeMapView(raw)
	} else {
		values = map[string]Scalar{}
	}

	if err != nil {
		return View{}, newError("read", ReasonProtocol, "malformed view response")
	}

	return View{
		values: values,
		applied: Position{
			Subject:  wire.Applied.Subject,
			Sequence: wire.Applied.Sequence,
		},
	}, nil
}
