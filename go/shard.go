package puls

import (
	"context"
	"sync"
	"time"

	"github.com/puls-company/puls-sdk/go/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// batchShard owns one stripe-aligned micro-batch queue, its pooled idle
// EmitStreams, and its shared cancel groups so concurrent callers spread lock
// traffic across 4 independent mutexes while keeping each batch aligned to a
// single server WAL stripe.
type batchShard struct {
	parent       *emitBatcher
	rpc          proto.SubjectsClient
	mu           sync.Mutex
	pending      []*pendingEmit
	timer        *time.Timer
	cancelGroups map[<-chan struct{}]*cancelGroup
	idleStreams  []*emitStream
	liveStreams  map[*emitStream]struct{}
	unary        unaryTracker
	idleTimer    *time.Timer
}

// onTimer flushes queued callers on this shard once the micro-batch linger window expires.
func (sh *batchShard) onTimer() {
	b := sh.parent
	sh.mu.Lock()
	sh.timer = nil
	if len(sh.pending) == 0 || b.closed.Load() {
		sh.mu.Unlock()

		return
	}

	var ready *[]*pendingEmit
	if b.tryClaimFlight() {
		ready = sh.takeBatchLocked()
		if ready == nil {
			b.activeFlights.Add(-1)
		}
	}

	if len(sh.pending) > 0 &&
		sh.timer == nil &&
		!b.closed.Load() {
		sh.timer = time.AfterFunc(b.maxWait, sh.onTimer)
	}

	sh.mu.Unlock()
	if ready != nil {
		sh.sendBatch(ready)
	}
}

// finishFlight detaches all completed batch items from their cancelGroups in
// one lock hold, releases their shard references back to pendingEmitPool, and
// returns the next queued batch on this shard so the caller goroutine loops
// directly without spawning a fresh goroutine per batch.
func (sh *batchShard) finishFlight(batch *[]*pendingEmit) *[]*pendingEmit {
	b := sh.parent
	items := *batch
	sh.mu.Lock()
	for _, item := range items {
		sh.detachCancelLocked(item)
	}

	var ready *[]*pendingEmit
	if len(sh.pending) > 0 && !b.closed.Load() {
		if len(sh.pending) >= b.maxBatch || b.activeFlights.Load() <= 1 {
			ready = sh.takeBatchLocked()
		} else if sh.timer == nil {
			sh.timer = time.AfterFunc(b.maxWait, sh.onTimer)
		}
	}

	sh.mu.Unlock()
	for _, item := range items {
		item.release()
	}

	clear(items)
	*batch = items[:0]
	pendingSlicePool.Put(batch)

	if ready != nil {
		return ready
	}

	b.activeFlights.Add(-1)
	if b.queued.Load() > 0 && !b.closed.Load() {
		b.kickQueued()
	}

	return nil
}

// takeBatchLocked pops up to maxBatch live items within maxBatchBytes sharing
// the head item's authorization header while discarding already-canceled items.
func (sh *batchShard) takeBatchLocked() *[]*pendingEmit {
	if len(sh.pending) == 0 {
		return nil
	}

	b := sh.parent
	before := len(sh.pending)
	buf := pendingSlicePool.Get()
	out := (*buf)[:0]
	var authKey string
	hasAuth := false
	batchBytes := 0
	keep := 0
	for i, item := range sh.pending {
		if item.state.Load() == emitCanceled {
			sh.detachCancelLocked(item)
			item.release()
			continue
		}

		fitsCount := len(out) < b.maxBatch
		fitsBytes := len(out) == 0 || batchBytes+item.wireBytes <= maxBatchBytes
		if fitsCount &&
			fitsBytes &&
			(!hasAuth || item.authKey == authKey) {
			if !hasAuth {
				authKey = item.authKey
				hasAuth = true
			}

			out = append(out, item)
			batchBytes += item.wireBytes
			continue
		}

		sh.pending[keep] = sh.pending[i]
		keep++
	}

	clear(sh.pending[keep:])
	if keep == 0 && cap(sh.pending) > 2*b.maxBatch {
		sh.pending = make([]*pendingEmit, 0, b.maxBatch)
	} else {
		sh.pending = sh.pending[:keep]
	}

	b.queued.Add(-int32(before - keep))
	if len(sh.pending) == 0 && sh.timer != nil {
		sh.timer.Stop()
		sh.timer = nil
	}

	if len(out) == 0 {
		*buf = out
		pendingSlicePool.Put(buf)

		return nil
	}

	*buf = out

	return buf
}

// sendBatch processes batch and drains any follow-up batches ready on this
// shard in a loop on the same worker goroutine, eliminating per-batch goroutine
// spawns while keeping idle Conns at zero goroutines.
func (sh *batchShard) sendBatch(batch *[]*pendingEmit) {
	for batch != nil {
		sh.sendOneBatch(batch)
		batch = sh.finishFlight(batch)
	}
}

// sendOneBatch atomically claims live items for transmission, executes one
// pooled EmitStream frame (falling back to unary EmitBatch or unary Emit when
// unsupported), and delivers each per-item Position or classified Error back to
// its waiting caller.
func (sh *batchShard) sendOneBatch(batch *[]*pendingEmit) {
	b := sh.parent
	items := *batch
	// Swap claimed items to the front so items retains all unique pointers for finishFlight.
	live := 0
	var maxDeadline time.Time
	allHaveDeadline := true
	for i, item := range items {
		if !item.state.CompareAndSwap(emitQueued, emitSending) {
			continue
		}

		if i != live {
			items[live], items[i] = items[i], items[live]
		}

		live++
		if item.deadline.IsZero() {
			allHaveDeadline = false
		} else if item.deadline.After(maxDeadline) {
			maxDeadline = item.deadline
		}
	}

	active := items[:live]
	if len(active) == 0 {
		return
	}

	callCtx := context.Background()
	var cancel context.CancelFunc
	if allHaveDeadline && !maxDeadline.IsZero() {
		callCtx, cancel = context.WithDeadline(callCtx, maxDeadline)
		defer cancel()
	}

	authKey := active[0].authKey
	if len(active) == 1 || b.transport.Load() >= modeUnary {
		unaryCtx, unaryCancel := context.WithCancel(callCtx)
		if !sh.registerUnaryCancel(&unaryCancel) {
			unaryCancel()
			closedErr := emitError(ReasonUnavailable, OutcomeRefused, "connection closed")
			for _, item := range active {
				item.resolve(emitOutcome{err: closedErr})
			}

			return
		}

		defer sh.unregisterUnaryCancel(&unaryCancel)
		defer unaryCancel()
		if authKey != "" {
			unaryCtx = metadata.NewOutgoingContext(unaryCtx,
				metadata.Pairs("authorization",
					authKey,
				),
			)
		}

		b.sendUnaryItems(unaryCtx, active)

		return
	}

	if b.transport.Load() == modeStream {
		err := sh.sendViaStream(callCtx, authKey, active)
		if err == nil {
			return
		}

		if status.Code(err) != codes.Unimplemented {
			classified := classifyRPCError(callCtx, "emit", err)
			for _, item := range active {
				item.resolve(emitOutcome{err: classified})
			}

			return
		}

		b.setTransport(modeBatch)
	}

	sh.sendUnaryBatch(callCtx, authKey, active)
}

// sendUnaryBatch falls back to unary EmitBatch (or unary Emit if unimplemented).
func (sh *batchShard) sendUnaryBatch(callCtx context.Context, authKey string, active []*pendingEmit) {
	b := sh.parent
	req := batchReqPool.Get()
	events := req.Events[:0]
	for _, item := range active {
		events = append(events, &item.wire)
	}

	req.Events = events
	defer func() {
		clear(req.Events)
		req.Events = req.Events[:0]
		batchReqPool.Put(req)
	}()

	unaryCtx, unaryCancel := context.WithCancel(callCtx)
	if !sh.registerUnaryCancel(&unaryCancel) {
		unaryCancel()
		closedErr := emitError(ReasonUnavailable, OutcomeRefused, "connection closed")
		for _, item := range active {
			item.resolve(emitOutcome{err: closedErr})
		}

		return
	}

	defer sh.unregisterUnaryCancel(&unaryCancel)
	defer unaryCancel()
	if authKey != "" {
		unaryCtx = metadata.NewOutgoingContext(unaryCtx, metadata.Pairs("authorization", authKey))
	}

	resp, err := sh.rpc.EmitBatch(unaryCtx, req)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			b.setTransport(modeUnary)
			b.sendUnaryItems(unaryCtx, active)

			return
		}

		classified := classifyRPCError(unaryCtx, "emit", err)
		for _, item := range active {
			item.resolve(emitOutcome{err: classified})
		}

		return
	}

	resolveProtoResults(active, resp.GetResults())
}
