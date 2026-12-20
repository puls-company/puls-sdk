package puls

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/puls-company/puls-sdk/go/internal/gate"
	"github.com/puls-company/puls-sdk/go/proto"
)

const (
	emitQueued int32 = iota
	emitSending
	emitCanceled
)

type emitOutcome struct {
	pos Position
	err error
}

// pendingEmit holds one caller's in-flight Event and reply channel. It is
// pooled and reference-counted across its two owners (caller and batch shard)
// so canceled callers can return immediately without racing sendBatch.
type pendingEmit struct {
	wire      proto.Event
	packedBuf [192]byte
	wireBytes int
	authKey   string
	deadline  time.Time
	state     atomic.Int32
	resolved  atomic.Bool
	refs      atomic.Int32
	reply     chan emitOutcome
	cg        *cancelGroup
	cgIndex   int
}

var pendingEmitPool = gate.NewPool(
	func() *pendingEmit {
		return &pendingEmit{
			reply:   make(chan emitOutcome, 1),
			cgIndex: -1,
		}
	},
)

// release decrements the two-owner reference count and returns p to
// pendingEmitPool once both the caller and the shard pipeline have finished.
func (p *pendingEmit) release() {
	if p.refs.Add(-1) != 0 {
		return
	}

	// Drain any outcome written before a canceling caller exited.
	select {
	case <-p.reply:
	default:
	}

	p.wire = proto.Event{}
	p.wireBytes = 0
	p.authKey = ""
	p.deadline = time.Time{}
	p.state.Store(emitQueued)
	p.resolved.Store(false)
	p.cg = nil
	p.cgIndex = -1
	pendingEmitPool.Put(p)
}

// resolve delivers an outcome exactly once so sendBatch and cancellation never
// race on item.reply.
func (p *pendingEmit) resolve(res emitOutcome) {
	if p.resolved.CompareAndSwap(false, true) {
		p.reply <- res
	}
}

// cancelOutcome transitions a queued item to canceled and reports OutcomeRefused
// when proven unsent, or OutcomeUnknown when sendBatch already claimed it.
func (p *pendingEmit) cancelOutcome() Outcome {
	if p.state.CompareAndSwap(emitQueued, emitCanceled) {
		return OutcomeRefused
	}

	return OutcomeUnknown
}

// cancelGroup multiplexes a shared ctx.Done() channel across concurrent callers
// on one shard so hundreds of workers never contend in sellock or releaseCancel.
type cancelGroup struct {
	done    <-chan struct{}
	errFn   func() error
	stop    chan struct{}
	watched bool
	fired   bool
	refs    int
	items   []*pendingEmit
}

var cancelGroupPool = gate.NewPool(
	func() *cancelGroup {
		return new(cancelGroup)
	},
)

// attachCancelLocked registers item under sh.mu and reports whether a shared
// watcher goroutine owns cancellation for this caller. Solo contexts avoid
// allocating a stop channel and recycle their cancelGroup on detach.
func (sh *batchShard) attachCancelLocked(ctx context.Context, item *pendingEmit, doneCh <-chan struct{}) bool {
	cg := sh.cancelGroups[doneCh]
	if cg == nil {
		cg = cancelGroupPool.Get()
		cg.done = doneCh
		cg.errFn = ctx.Err
		sh.cancelGroups[doneCh] = cg
	}

	cg.refs++
	item.cg = cg
	if cg.refs < 2 {
		return false
	}

	item.cgIndex = len(cg.items)
	cg.items = append(cg.items, item)
	if !cg.watched {
		cg.watched = true
		cg.stop = make(chan struct{})
		go sh.watchCancel(cg)
	}

	return true
}

// detachCancelLocked unregisters item from its cancelGroup under sh.mu.
// Safe to call multiple times; once item.cg is cleared it is a no-op.
func (sh *batchShard) detachCancelLocked(item *pendingEmit) {
	cg := item.cg
	if cg == nil {
		return
	}

	if idx := item.cgIndex; idx >= 0 &&
		idx < len(cg.items) &&
		cg.items[idx] == item {
		last := len(cg.items) - 1
		if idx != last {
			moved := cg.items[last]
			cg.items[idx] = moved
			moved.cgIndex = idx
		}

		cg.items[last] = nil
		cg.items = cg.items[:last]
		item.cgIndex = -1
	}

	item.cg = nil
	cg.refs--
	if cg.refs == 0 {
		if sh.cancelGroups[cg.done] == cg {
			delete(sh.cancelGroups, cg.done)
		}

		if !cg.watched {
			*cg = cancelGroup{}
			cancelGroupPool.Put(cg)

			return
		}

		if !cg.fired {
			close(cg.stop)
		}
	}
}

// releaseCancel detaches a non-shared caller from its cancelGroup on exit.
func (sh *batchShard) releaseCancel(item *pendingEmit) {
	sh.mu.Lock()
	sh.detachCancelLocked(item)
	sh.mu.Unlock()
}

// watchCancel listens once on a shared ctx.Done() channel for this shard and
// resolves every waiting sibling item if that context cancels.
func (sh *batchShard) watchCancel(cg *cancelGroup) {
	select {
	case <-cg.done:
		cause := cg.errFn()
		sh.mu.Lock()
		cg.fired = true
		if sh.cancelGroups[cg.done] == cg {
			delete(sh.cancelGroups, cg.done)
		}

		items := cg.items
		cg.items = nil
		for _, item := range items {
			item.cgIndex = -1
			outcome := item.cancelOutcome()
			sh.detachCancelLocked(item)
			// item.reply is buffered (cap 1) and written at most once, so
			// resolving under sh.mu never blocks and guarantees watchCancel
			// never touches item after releasing sh.mu.
			item.resolve(emitOutcome{err: contextError("emit", cause, outcome)})
		}

		sh.mu.Unlock()

	case <-cg.stop:
	}
}
