package puls

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxErrorMessageBytes = 256

// Reason classifies an SDK failure without leaking transport or server internals.
type Reason string

const (
	ReasonInvalidInput     Reason = "invalid_input"
	ReasonUnauthenticated  Reason = "unauthenticated"
	ReasonPermissionDenied Reason = "permission_denied"
	ReasonOverloaded       Reason = "overloaded"
	ReasonViewFailed       Reason = "view_failed"
	ReasonCanceled         Reason = "canceled"
	ReasonDeadlineExceeded Reason = "deadline_exceeded"
	ReasonUnavailable      Reason = "unavailable"
	ReasonProtocol         Reason = "protocol"
	ReasonInternal         Reason = "internal"
)

// Outcome reports whether an Emit attempt was definitely refused or left an
// uncertain admission outcome. Read and Connect errors always use OutcomeNone.
type Outcome uint8

const (
	OutcomeNone Outcome = iota
	OutcomeRefused
	OutcomeUnknown
)

// String returns the canonical lowercase label for an Outcome.
func (o Outcome) String() string {
	switch o {
	case OutcomeRefused:
		return "refused"

	case OutcomeUnknown:
		return "unknown"

	default:
		return "none"
	}
}

// Error is the typed failure returned by SDK operations. For Emit failures,
// Outcome distinguishes definite refusal (OutcomeRefused) from an uncertain
// admission (OutcomeUnknown) that should be retried with the same ID and input.
type Error struct {
	Op      string
	Reason  Reason
	Outcome Outcome
	Message string
	cause   error
}

// Error formats the operation, reason, outcome, and bounded message without secrets.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}

	var b strings.Builder
	b.WriteString("puls ")
	b.WriteString(e.Op)
	b.WriteString(" (")
	b.WriteString(string(e.Reason))
	if e.Outcome != OutcomeNone {
		b.WriteString(", ")
		b.WriteString(e.Outcome.String())
	}

	b.WriteByte(')')
	if e.Message != "" {
		b.WriteString(": ")
		b.WriteString(e.Message)
	}

	return b.String()
}

// Unwrap returns the underlying context error when cancellation or deadline
// expiry caused the failure, allowing errors.Is(err, context.Canceled) and
// errors.Is(err, context.DeadlineExceeded).
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}

	return e.cause
}

// Refused reports whether err is a typed SDK error proving the Emit attempt was
// definitely not admitted.
func Refused(err error) bool {
	var e *Error
	if errors.As(err, &e) {
		return e.Outcome == OutcomeRefused
	}

	return false
}

// Unknown reports whether err is a typed SDK error whose Emit admission outcome
// is uncertain and may have been accepted by the server.
func Unknown(err error) bool {
	var e *Error
	if errors.As(err, &e) {
		return e.Outcome == OutcomeUnknown
	}

	return false
}

// newError constructs an Error with the given operation, reason, and message.
func newError(op string, reason Reason, msg string) *Error {
	return &Error{
		Op:      op,
		Reason:  reason,
		Message: sanitizeMessage(msg),
	}
}

// emitError constructs a classified Emit Error with an explicit Outcome.
func emitError(reason Reason, outcome Outcome, msg string) *Error {
	return &Error{
		Op:      "emit",
		Reason:  reason,
		Outcome: outcome,
		Message: sanitizeMessage(msg),
	}
}

// contextError classifies a local context error while preserving errors.Is
// matching against context.Canceled and context.DeadlineExceeded.
func contextError(op string, err error, outcome Outcome) *Error {
	if errors.Is(err, context.DeadlineExceeded) {
		return &Error{
			Op:      op,
			Reason:  ReasonDeadlineExceeded,
			Outcome: outcome,
			Message: "deadline exceeded",
			cause:   context.DeadlineExceeded,
		}
	}

	return &Error{
		Op:      op,
		Reason:  ReasonCanceled,
		Outcome: outcome,
		Message: "context canceled",
		cause:   context.Canceled,
	}
}

// classifyRPCError translates a transport or server RPC error for op ("emit" or
// "read") into a typed SDK Error. For Emit, ambiguous transport or deadline
// errors after submission are classified as OutcomeUnknown.
func classifyRPCError(ctx context.Context, op string, err error) *Error {
	if err == nil {
		return nil
	}

	var existing *Error
	if errors.As(err, &existing) {
		return existing
	}

	unknownOutcome := OutcomeNone
	if op == "emit" {
		unknownOutcome = OutcomeUnknown
	}

	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return contextError(op, err, unknownOutcome)
	}

	st, ok := status.FromError(err)
	if !ok {
		if ctx != nil && ctx.Err() != nil {
			return contextError(op, ctx.Err(), unknownOutcome)
		}

		return &Error{
			Op:      op,
			Reason:  ReasonUnavailable,
			Outcome: unknownOutcome,
			Message: "transport failure",
		}
	}

	return classifyCode(op, st.Code(), st.Message())
}

// classifyCode maps a gRPC status code onto a typed Error for op ("emit" or
// "read"). For Emit, only explicit pre-admission rejections are Refused;
// everything else after possible submission is Unknown.
func classifyCode(op string, code codes.Code, msg string) *Error {
	var (
		reason      Reason
		emitOutcome Outcome
		cause       error
	)
	switch code {
	case codes.InvalidArgument:
		reason, emitOutcome = ReasonInvalidInput, OutcomeRefused

	case codes.Unauthenticated:
		reason, emitOutcome = ReasonUnauthenticated, OutcomeRefused

	case codes.PermissionDenied:
		reason, emitOutcome = ReasonPermissionDenied, OutcomeRefused

	case codes.ResourceExhausted:
		reason, emitOutcome = ReasonOverloaded, OutcomeRefused

	case codes.Unimplemented:
		reason, emitOutcome = ReasonProtocol, OutcomeRefused

	case codes.FailedPrecondition:
		if op == "read" {
			reason = ReasonViewFailed
		} else {
			reason, emitOutcome = ReasonInternal, OutcomeUnknown
		}

	case codes.Canceled:
		reason, emitOutcome, cause = ReasonCanceled, OutcomeUnknown, context.Canceled

	case codes.DeadlineExceeded:
		reason, emitOutcome, cause = ReasonDeadlineExceeded, OutcomeUnknown, context.DeadlineExceeded

	case codes.Unavailable:
		reason, emitOutcome = ReasonUnavailable, OutcomeUnknown

	default:
		reason, emitOutcome = ReasonInternal, OutcomeUnknown
	}

	outcome := OutcomeNone
	if op == "emit" {
		outcome = emitOutcome
	}

	return &Error{
		Op:      op,
		Reason:  reason,
		Outcome: outcome,
		Message: sanitizeMessage(msg),
		cause:   cause,
	}
}

// sanitizeMessage caps untrusted diagnostic text and strips control characters
// so remote error strings cannot inject log newlines or bloat diagnostics.
func sanitizeMessage(msg string) string {
	if msg == "" {
		return ""
	}

	needsClean := len(msg) > maxErrorMessageBytes
	if !needsClean {
		for i := range len(msg) {
			if msg[i] < 0x20 || msg[i] == 0x7f {
				needsClean = true
				break
			}
		}
	}

	if !needsClean {
		return msg
	}

	limit := min(len(msg), maxErrorMessageBytes)
	var b strings.Builder
	b.Grow(limit)
	for i := range limit {
		c := msg[i]
		if c < 0x20 || c == 0x7f {
			b.WriteByte(' ')
		} else {
			b.WriteByte(c)
		}
	}

	return strings.TrimSpace(b.String())
}
