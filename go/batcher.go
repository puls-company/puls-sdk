package puls

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/puls-company/puls-sdk/go/internal/gate"
	"github.com/puls-company/puls-sdk/go/proto"
	"google.golang.org/grpc/metadata"
)

const (
	batchShards        = 4
	defaultMaxBatch    = 256
	maxAllowedBatch    = 1024
	maxBatchBytes      = 1 << 20
	defaultMaxWait     = 250 * time.Microsecond
	defaultMaxInFlight = 32
	defaultMaxPending  = 2048
)

type emitRequest struct {
	subject string
	event   string
	id      string
	packed  []byte
}

// transportMode encodes the monotonic fallback chain for emitBatcher:
// modeStream -> modeBatch -> modeUnary.
const (
	modeStream uint32 = iota
	modeBatch
	modeUnary
)

// emitBatcher transparently coalesces concurrent Subject.Emit callers into
// stripe-aligned EmitStream/EmitBatch RPCs while sending solo/idle calls
// immediately via unary Emit with zero mutex locks. Idle Conns hold zero
// goroutines.
type emitBatcher struct {
	rpc           proto.SubjectsClient
	auth          callAuth
	maxBatch      int
	maxWait       time.Duration
	maxInFlight   int32
	closed        atomic.Bool
	transport     atomic.Uint32
	activeFlights atomic.Int32
	queued        atomic.Int32
	shards        [batchShards]batchShard
}

// setTransport advances b's transport mode monotonically without ever
// re-enabling a previously rejected RPC mode.
func (b *emitBatcher) setTransport(next uint32) {
	for {
		cur := b.transport.Load()
		if cur >= next || b.transport.CompareAndSwap(cur, next) {
			return
		}
	}
}

var (
	pendingSlicePool = gate.NewPool(
		func() *[]*pendingEmit {
			s := make([]*pendingEmit, 0, defaultMaxBatch)

			return &s
		},
	)
	batchReqPool = gate.NewPool(
		func() *proto.EmitBatchRequest {
			return &proto.EmitBatchRequest{
				Events: make([]*proto.Event, 0, defaultMaxBatch),
			}
		},
	)
)

// newEmitBatcher constructs a 4-shard adaptive batcher from normalized
// BatchConfig, assigning each shard round-robin across rpcs.
func newEmitBatcher(rpcs []proto.SubjectsClient, cfg BatchConfig, auth callAuth) *emitBatcher {
	maxBatch := cfg.MaxBatch
	if maxBatch <= 0 {
		maxBatch = defaultMaxBatch
	} else if maxBatch > maxAllowedBatch {
		maxBatch = maxAllowedBatch
	}

	maxWait := cfg.MaxWait
	if maxWait <= 0 {
		maxWait = defaultMaxWait
	}

	maxInFlight := cfg.MaxInFlight
	if maxInFlight <= 0 {
		maxInFlight = defaultMaxInFlight
	}

	b := &emitBatcher{
		rpc:         rpcs[0],
		auth:        auth,
		maxBatch:    maxBatch,
		maxWait:     maxWait,
		maxInFlight: int32(maxInFlight),
	}
	for i := range b.shards {
		b.shards[i] = batchShard{
			parent:       b,
			rpc:          rpcs[i%len(rpcs)],
			pending:      make([]*pendingEmit, 0, maxBatch),
			cancelGroups: make(map[<-chan struct{}]*cancelGroup),
		}
	}

	return b
}

// emitItem dispatches one Event immediately when idle (lock-free) or coalesces
// it into its stripe-aligned shard when sibling emits are already in flight.
// Ownership of item (from pendingEmitPool) transfers to emitItem on all paths.
func (b *emitBatcher) emitItem(ctx context.Context, item *pendingEmit, req emitRequest) (Position, error) {
	if b.transport.Load() >= modeUnary {
		pos, err := sendUnaryEmit(b.auth.apply(ctx), b.rpc, req)
		pendingEmitPool.Put(item)

		return pos, err
	}

	if b.activeFlights.Load() == 0 &&
		b.queued.Load() == 0 &&
		b.activeFlights.CompareAndSwap(0, 1) {
		pos, err := sendUnaryEmit(b.auth.apply(ctx), b.rpc, req)
		pendingEmitPool.Put(item)
		b.activeFlights.Add(-1)
		if b.queued.Load() > 0 && !b.closed.Load() {
			b.kickQueued()
		}

		return pos, err
	}

	authKey, traceparent := b.auth.batchHeaders(ctx)
	dl, _ := ctx.Deadline()
	item.wire = proto.Event{
		Subject:     req.subject,
		Id:          req.id,
		Code:        req.event,
		PackedInput: req.packed,
		Traceparent: traceparent,
	}
	item.wireBytes = len(req.subject) + len(req.id) + len(req.event) + len(traceparent) + len(
		req.packed,
	) + 32
	item.authKey = authKey
	item.deadline = dl
	item.state.Store(emitQueued)
	item.refs.Store(2)
	defer item.release()

	sh := &b.shards[subjectShard(req.subject)]
	doneCh := ctx.Done()
	sharedCancel := false
	sh.mu.Lock()
	if b.closed.Load() {
		sh.mu.Unlock()
		item.release()

		return Position{}, emitError(ReasonUnavailable, OutcomeRefused, "connection closed")
	}

	if err := ctx.Err(); err != nil {
		sh.mu.Unlock()
		item.release()

		return Position{}, contextError("emit", err, OutcomeRefused)
	}

	if doneCh != nil {
		sharedCancel = sh.attachCancelLocked(ctx, item, doneCh)
	}

	sh.pending = append(sh.pending, item)
	b.queued.Add(1)
	var ready *[]*pendingEmit
	if len(sh.pending) >= b.maxBatch && b.tryClaimFlight() {
		ready = sh.takeBatchLocked()
		if ready == nil {
			b.activeFlights.Add(-1)
		}
	} else if sh.timer == nil {
		sh.timer = time.AfterFunc(b.maxWait, sh.onTimer)
	}

	sh.mu.Unlock()
	if ready != nil {
		go sh.sendBatch(ready)
	}

	if doneCh == nil || sharedCancel {
		res := <-item.reply

		return res.pos, res.err
	}

	select {
	case res := <-item.reply:
		return res.pos, res.err

	case <-doneCh:
		sh.releaseCancel(item)
		outcome := item.cancelOutcome()
		item.resolved.CompareAndSwap(false, true)

		return Position{}, contextError("emit", ctx.Err(), outcome)
	}
}

// tryClaimFlight atomically reserves one global in-flight RPC slot.
func (b *emitBatcher) tryClaimFlight() bool {
	for {
		cur := b.activeFlights.Load()
		if cur >= b.maxInFlight {
			return false
		}

		if b.activeFlights.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// kickQueued dispatches full batches (or any pending shard when completely idle)
// without prematurely flushing small batches that are still coalescing.
func (b *emitBatcher) kickQueued() {
	if b.queued.Load() == 0 || b.closed.Load() {
		return
	}

	for i := range b.shards {
		if b.queued.Load() == 0 || b.closed.Load() {
			return
		}

		sh := &b.shards[i]
		sh.mu.Lock()
		var ready *[]*pendingEmit
		if !b.closed.Load() &&
			len(sh.pending) > 0 &&
			(len(sh.pending) >= b.maxBatch || b.activeFlights.Load() == 0) &&
			b.tryClaimFlight() {
			ready = sh.takeBatchLocked()
			if ready == nil {
				b.activeFlights.Add(-1)
			}
		}

		sh.mu.Unlock()
		if ready != nil {
			go sh.sendBatch(ready)
		}
	}
}

// sendUnaryItems replays active items individually via unary Emit when only one
// item remains or when talking to a server that does not implement EmitBatch.
func (b *emitBatcher) sendUnaryItems(callCtx context.Context, active []*pendingEmit) {
	for _, item := range active {
		if item.resolved.Load() {
			continue
		}

		ctx := callCtx
		if item.wire.Traceparent != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", item.wire.Traceparent)
		}

		wire, err := b.rpc.Emit(ctx, &item.wire)
		if err != nil {
			item.resolve(emitOutcome{err: classifyRPCError(ctx, "emit", err)})
			continue
		}

		pos, posErr := validateEmitPosition(item.wire.Subject, wire)
		item.resolve(
			emitOutcome{
				pos: pos,
				err: posErr,
			},
		)
	}
}

// subjectShard maps subject onto one of 4 shards matching the server's 4 WAL
// stripes (FNV-1a mod 16 divided by 4) so EmitBatch RPCs avoid cross-stripe fanout.
func subjectShard(subject string) int {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	var h uint32 = offset32
	for i := range len(subject) {
		h ^= uint32(subject[i])
		h *= prime32
	}

	return int((h & 15) >> 2)
}

// close marks b closed, refuses unsent queued items, cancels pooled/live
// streams and in-flight unary fallbacks, and stops all shard timers.
func (b *emitBatcher) close() {
	b.closed.Store(true)
	closedErr := emitError(ReasonUnavailable, OutcomeRefused, "connection closed")
	for i := range b.shards {
		sh := &b.shards[i]
		sh.mu.Lock()
		if sh.timer != nil {
			sh.timer.Stop()
			sh.timer = nil
		}

		if sh.idleTimer != nil {
			sh.idleTimer.Stop()
			sh.idleTimer = nil
		}

		queued := sh.pending
		sh.pending = nil
		b.queued.Add(-int32(len(queued)))
		for _, item := range queued {
			outcome := item.cancelOutcome()
			sh.detachCancelLocked(item)
			err := closedErr
			if outcome != OutcomeRefused {
				err = emitError(ReasonUnavailable, OutcomeUnknown, "connection closed")
			}

			item.resolve(emitOutcome{err: err})
		}

		var streams []*emitStream
		for s := range sh.liveStreams {
			streams = append(streams, s)
		}

		cancels := sh.unary.drain()
		sh.liveStreams = nil
		sh.idleStreams = nil
		sh.mu.Unlock()
		for _, item := range queued {
			item.release()
		}

		for _, s := range streams {
			s.cancel()
		}

		for _, cancel := range cancels {
			cancel()
		}
	}
}
