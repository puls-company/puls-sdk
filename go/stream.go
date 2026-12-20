package puls

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/puls-company/puls-sdk/go/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	streamIdleTTL          = 5 * time.Second
	maxStreamRetainedBuf   = 128 << 10
	maxStreamRetainedItems = 512
)

// emitStream wraps one persistent bidirectional EmitStream RPC bound to a
// single authorization header along with reusable request/response buffers so
// successive micro-batches avoid per-batch HTTP/2 setup and protobuf reflection.
type emitStream struct {
	stream   proto.Subjects_EmitStreamClient
	cancel   context.CancelFunc
	authKey  string
	lastUsed time.Time
	req      proto.EmitBatchRequest
	resp     proto.EmitBatchResponse
	reqBuf   []byte
	results  []proto.PackedResult
}

// sendViaStream transmits active as one packed_events frame over a pooled
// EmitStream, decodes packed_results, and resolves every waiting caller. It
// returns an error only when the stream transport itself failed before
// resolution (so callers can fall back to EmitBatch on codes.Unimplemented).
func (sh *batchShard) sendViaStream(callCtx context.Context, authKey string, active []*pendingEmit) error {
	s, err := sh.checkoutStream(callCtx, authKey)
	if err != nil {
		return err
	}

	buf := proto.AppendPackedEventsHeader(s.reqBuf[:0], len(active))
	for _, item := range active {
		buf = proto.AppendPackedEvent(buf,
			proto.PackedEvent{
				Subject:     item.wire.Subject,
				ID:          item.wire.Id,
				Code:        item.wire.Code,
				Traceparent: item.wire.Traceparent,
				PackedInput: item.wire.PackedInput,
			},
		)
	}

	s.reqBuf = buf
	s.req.Events = nil
	s.req.PackedEvents = buf

	var stopWatch func() bool
	if callCtx.Done() != nil {
		stopWatch = context.AfterFunc(callCtx, s.cancel)
	}

	err = s.stream.Send(&s.req)
	// Per grpc-go ClientStream semantics, Send returns io.EOF when the server
	// closed the stream with a status; RecvMsg surfaces that actual status error.
	if err == nil || errors.Is(err, io.EOF) {
		s.resp.Reset()
		err = s.stream.RecvMsg(&s.resp)
	}

	if stopWatch != nil && !stopWatch() {
		sh.retireStream(s)

		return status.FromContextError(callCtx.Err()).Err()
	}

	if err != nil {
		sh.retireStream(s)

		return err
	}

	ok := false
	if packed := s.resp.GetPackedResults(); len(packed) > 0 {
		ok = resolvePackedResults(s, active, packed)
	} else {
		ok = resolveProtoResults(active, s.resp.GetResults())
	}

	s.resp.Reset()
	if !ok {
		sh.retireStream(s)

		return nil
	}

	sh.checkinStream(s)

	return nil
}

// retireStream removes s from liveStreams and cancels its stream context.
func (sh *batchShard) retireStream(s *emitStream) {
	sh.mu.Lock()
	delete(sh.liveStreams, s)
	sh.mu.Unlock()
	s.cancel()
}

// resolvePackedResults decodes a packed_results frame into s.results, delivers
// per-item outcomes, and reports whether the frame matched active.
func resolvePackedResults(s *emitStream, active []*pendingEmit, packed []byte) bool {
	decoded, err := proto.DecodePackedResultsInto(packed, s.results[:0])
	s.results = decoded
	if err != nil || len(decoded) != len(active) {
		clear(s.results)
		s.results = s.results[:0]
		mismatch := emitError(ReasonProtocol, OutcomeUnknown,
			"mismatched packed batch emit response",
		)
		for _, item := range active {
			item.resolve(emitOutcome{err: mismatch})
		}

		return false
	}

	for i, res := range decoded {
		if res.Code != 0 {
			active[i].resolve(
				emitOutcome{
					err: classifyCode("emit", codes.Code(res.Code), res.Message),
				},
			)
			continue
		}

		if res.Sequence == 0 {
			active[i].resolve(
				emitOutcome{
					err: emitError(ReasonProtocol, OutcomeUnknown, "invalid emit position"),
				},
			)
			continue
		}

		active[i].resolve(
			emitOutcome{
				pos: Position{
					Subject:  active[i].wire.Subject,
					Sequence: res.Sequence,
				},
			},
		)
	}

	clear(s.results)
	s.results = s.results[:0]

	return true
}

// resolveProtoResults delivers per-item outcomes from a repeated EmitResult slice
// and reports whether the frame length matched active.
func resolveProtoResults(active []*pendingEmit, results []*proto.EmitResult) bool {
	if len(results) != len(active) {
		mismatch := emitError(ReasonProtocol, OutcomeUnknown,
			"mismatched batch emit response length",
		)
		for _, item := range active {
			item.resolve(emitOutcome{err: mismatch})
		}

		return false
	}

	for i, res := range results {
		if res == nil {
			active[i].resolve(
				emitOutcome{
					err: emitError(ReasonProtocol, OutcomeUnknown, "missing batch emit result"),
				},
			)
			continue
		}

		if res.GetCode() != 0 {
			active[i].resolve(
				emitOutcome{
					err: classifyCode("emit", codes.Code(res.GetCode()), res.GetMessage()),
				},
			)
			continue
		}

		pos, err := validateEmitPosition(active[i].wire.Subject, res.GetPosition())
		active[i].resolve(
			emitOutcome{
				pos: pos,
				err: err,
			},
		)
	}

	return true
}

// checkoutStream returns a live idle EmitStream matching authKey or opens a
// fresh stream bounded by callCtx during dial so unreachable servers cannot
// leak activeFlights slots.
func (sh *batchShard) checkoutStream(callCtx context.Context, authKey string) (*emitStream, error) {
	sh.mu.Lock()
	var picked *emitStream
	var dead []*emitStream
	for i := len(sh.idleStreams) - 1; i >= 0; i-- {
		cand := sh.idleStreams[i]
		if cand.authKey != authKey {
			continue
		}

		last := len(sh.idleStreams) - 1
		sh.idleStreams[i] = sh.idleStreams[last]
		sh.idleStreams[last] = nil
		sh.idleStreams = sh.idleStreams[:last]
		if cand.stream.Context().Err() != nil {
			delete(sh.liveStreams, cand)
			dead = append(dead, cand)
			continue
		}

		picked = cand
		break
	}

	if len(sh.idleStreams) == 0 && sh.idleTimer != nil {
		sh.idleTimer.Stop()
		sh.idleTimer = nil
	}

	sh.mu.Unlock()
	for _, d := range dead {
		d.cancel()
	}

	if picked != nil {
		return picked, nil
	}

	if sh.parent.closed.Load() {
		return nil, status.Error(codes.Unavailable, "connection closed")
	}

	streamCtx, cancel := context.WithCancel(context.Background())
	if authKey != "" {
		streamCtx = metadata.NewOutgoingContext(streamCtx, metadata.Pairs("authorization", authKey))
	}

	var stopDial func() bool
	if callCtx.Done() != nil {
		stopDial = context.AfterFunc(callCtx, cancel)
	}

	stream, err := sh.rpc.EmitStream(streamCtx)
	if stopDial != nil && !stopDial() {
		cancel()

		return nil, status.FromContextError(callCtx.Err()).Err()
	}

	if err != nil {
		cancel()

		return nil, err
	}

	s := &emitStream{
		stream:  stream,
		cancel:  cancel,
		authKey: authKey,
		reqBuf:  make([]byte, 0, 8192),
		results: make([]proto.PackedResult, 0, defaultMaxBatch),
	}
	sh.mu.Lock()
	if sh.parent.closed.Load() {
		sh.mu.Unlock()
		cancel()

		return nil, status.Error(codes.Unavailable, "connection closed")
	}

	if sh.liveStreams == nil {
		sh.liveStreams = make(map[*emitStream]struct{}, 4)
	}

	sh.liveStreams[s] = struct{}{}
	sh.mu.Unlock()

	return s, nil
}

// checkinStream returns a healthy stream to the shard's bounded idle pool or
// closes it if the batcher is closed, streaming is disabled, or the pool is full.
func (sh *batchShard) checkinStream(s *emitStream) {
	b := sh.parent
	if b.closed.Load() ||
		b.transport.Load() > modeStream ||
		s.stream.Context().Err() != nil {
		sh.retireStream(s)

		return
	}

	s.lastUsed = time.Now()
	if cap(s.reqBuf) > maxStreamRetainedBuf {
		s.reqBuf = make([]byte, 0, 8192)
	}

	if cap(s.results) > maxStreamRetainedItems {
		s.results = make([]proto.PackedResult, 0, defaultMaxBatch)
	}

	maxIdle := max(2, int(b.maxInFlight)/batchShards+1)
	sh.mu.Lock()
	if b.closed.Load() || len(sh.idleStreams) >= maxIdle {
		delete(sh.liveStreams, s)
		sh.mu.Unlock()
		s.cancel()

		return
	}

	sh.idleStreams = append(sh.idleStreams, s)
	if sh.idleTimer == nil {
		sh.idleTimer = time.AfterFunc(streamIdleTTL, sh.closeIdleStreams)
	}

	sh.mu.Unlock()
}

// closeIdleStreams closes pooled streams that have sat idle beyond
// streamIdleTTL so quiescent Conns retain zero open streams or timers.
func (sh *batchShard) closeIdleStreams() {
	now := time.Now()
	var expired []*emitStream
	sh.mu.Lock()
	sh.idleTimer = nil
	keep := 0
	for _, s := range sh.idleStreams {
		if sh.parent.closed.Load() ||
			now.Sub(s.lastUsed) >= streamIdleTTL ||
			s.stream.Context().Err() != nil {
			delete(sh.liveStreams, s)
			expired = append(expired, s)
			continue
		}

		sh.idleStreams[keep] = s
		keep++
	}

	clear(sh.idleStreams[keep:])
	sh.idleStreams = sh.idleStreams[:keep]
	if len(sh.idleStreams) > 0 {
		sh.idleTimer = time.AfterFunc(streamIdleTTL, sh.closeIdleStreams)
	}

	sh.mu.Unlock()
	for _, s := range expired {
		s.cancel()
	}
}

// close marks the batcher closed, refuses any unsent queued Emits, stops all
// shard timers, and cancels every open EmitStream (both idle and active).
// unaryTracker tracks cancel handles for in-flight unary fallback RPCs so
// emitBatcher.close cancels them promptly. Callers must hold the shard mutex.
type unaryTracker struct {
	cancels map[*context.CancelFunc]struct{}
}

// add records c for prompt cancellation on close.
func (u *unaryTracker) add(c *context.CancelFunc) {
	if u.cancels == nil {
		u.cancels = make(map[*context.CancelFunc]struct{}, 4)
	}

	u.cancels[c] = struct{}{}
}

// remove deletes a completed cancel handle.
func (u *unaryTracker) remove(c *context.CancelFunc) {
	delete(u.cancels, c)
}

// drain detaches and returns all tracked cancel functions.
func (u *unaryTracker) drain() []context.CancelFunc {
	if len(u.cancels) == 0 {
		u.cancels = nil

		return nil
	}

	out := make([]context.CancelFunc, 0, len(u.cancels))
	for c := range u.cancels {
		out = append(out, *c)
	}

	u.cancels = nil

	return out
}

// registerUnaryCancel tracks one in-flight unary fallback call so Conn.Close
// cancels it promptly, returning false if the batcher is already closed.
func (sh *batchShard) registerUnaryCancel(c *context.CancelFunc) bool {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.parent.closed.Load() {
		return false
	}

	sh.unary.add(c)

	return true
}

// unregisterUnaryCancel removes one completed unary fallback cancel handle.
func (sh *batchShard) unregisterUnaryCancel(c *context.CancelFunc) {
	sh.mu.Lock()
	sh.unary.remove(c)
	sh.mu.Unlock()
}
