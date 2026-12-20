package puls

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"io"
	"math"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/puls-company/puls-sdk/go/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func batchPendingCount(b *emitBatcher) int {
	total := 0
	for i := range b.shards {
		b.shards[i].mu.Lock()
		total += len(b.shards[i].pending)
		b.shards[i].mu.Unlock()
	}

	return total
}

func batchCancelGroupCount(b *emitBatcher) int {
	total := 0
	for i := range b.shards {
		b.shards[i].mu.Lock()
		total += len(b.shards[i].cancelGroups)
		b.shards[i].mu.Unlock()
	}

	return total
}

func asSDKError(t *testing.T, err error) *Error {
	t.Helper()
	var sdkErr *Error
	require.True(t, errors.As(err, &sdkErr), "expected *Error, got %T (%v)", err, err)

	return sdkErr
}

type blockedEmit struct {
	grpc.ClientConnInterface
	entered chan string
	release chan struct{}
}

func (c *blockedEmit) NewStream(_ context.Context, _ *grpc.StreamDesc, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, status.Error(codes.Unimplemented, "no stream")
}

func (c *blockedEmit) Invoke(ctx context.Context, _ string, in, out any, _ ...grpc.CallOption) error {
	ev := in.(*proto.Event)
	c.entered <- ev.Subject
	select {
	case <-c.release:
		pos := out.(*proto.Position)
		pos.Subject = ev.Subject
		pos.Sequence = 1

		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestEmitSharesCancelableCapacityAcrossSubjects(t *testing.T) {
	transport := &blockedEmit{
		entered: make(chan string, 2),
		release: make(chan struct{}),
	}
	defaultClient := New(transport)
	defer defaultClient.Close()
	require.Equal(t, defaultMaxPending, defaultClient.permits.Limit())

	c := New(transport, WithBatching(BatchConfig{MaxPending: 1}))
	defer c.Close()
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	done := make(chan error, 1)
	go func() {
		_, err := c.Subject("a").Emit(ctx, "go", ID("one"))
		done <- err
	}()
	require.Equal(t, "a", <-transport.entered)

	wait, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	_, err := c.Subject("b").Emit(wait, "go", ID("two"))
	require.True(t, Refused(err), "pre-send permit timeout must be Refused: %v", err)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, ReasonDeadlineExceeded, asSDKError(t, err).Reason)

	select {
	case id := <-transport.entered:
		t.Fatalf("canceled waiter reached transport for %s", id)

	default:
	}

	close(transport.release)
	require.NoError(t, <-done)

	pos, err := c.Subject("b").Emit(ctx, "go", ID("two"))
	require.NoError(t, err)
	require.Equal(t,
		Position{
			Subject:  "b",
			Sequence: 1,
		},
		pos,
	)
}

type mockBatchTransport struct {
	grpc.ClientConnInterface
	firstEntered chan struct{}
	releaseFirst chan struct{}
	unimpl       bool
	enableStream bool
	streamOpens  atomic.Int64
	streamFrames atomic.Int64
	batchCalls   atomic.Int64
	unaryCalls   atomic.Int64
	maxBatchSeen atomic.Int64
	seq          atomic.Uint64
	failSubject  string
}

type mockEmitStream struct {
	grpc.ClientStream
	ctx    context.Context
	parent *mockBatchTransport
	mu     sync.Mutex
	reply  *proto.EmitBatchResponse
}

func (s *mockEmitStream) Context() context.Context {
	return s.ctx
}

func (s *mockEmitStream) SendMsg(m any) error {
	if err := s.ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}

	req := m.(*proto.EmitBatchRequest)
	s.parent.streamFrames.Add(1)
	if packed := req.GetPackedEvents(); len(packed) > 0 {
		events, err := proto.DecodePackedEventsInto(packed, nil)
		if err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}

		if n := int64(len(events)); n > s.parent.maxBatchSeen.Load() {
			s.parent.maxBatchSeen.Store(n)
		}

		resBuf := proto.AppendPackedResultsHeader(nil, len(events))
		for _, ev := range events {
			if ev.Subject == s.parent.failSubject {
				resBuf = proto.AppendPackedResultErr(resBuf, uint32(codes.InvalidArgument),
					"bad subject",
				)
				continue
			}

			resBuf = proto.AppendPackedResultOK(resBuf, s.parent.seq.Add(1))
		}

		s.mu.Lock()
		s.reply = &proto.EmitBatchResponse{PackedResults: resBuf}
		s.mu.Unlock()

		return nil
	}

	if n := int64(len(req.Events)); n > s.parent.maxBatchSeen.Load() {
		s.parent.maxBatchSeen.Store(n)
	}

	resp := &proto.EmitBatchResponse{
		Results: make([]*proto.EmitResult, len(req.Events)),
	}
	for i, ev := range req.Events {
		if ev.Subject == s.parent.failSubject {
			resp.Results[i] = &proto.EmitResult{
				Code:    uint32(codes.InvalidArgument),
				Message: "bad subject",
			}
			continue
		}

		resp.Results[i] = &proto.EmitResult{
			Position: &proto.Position{
				Subject:  ev.Subject,
				Sequence: s.parent.seq.Add(1),
			},
		}
	}

	s.mu.Lock()
	s.reply = resp
	s.mu.Unlock()

	return nil
}

func (s *mockEmitStream) RecvMsg(m any) error {
	if err := s.ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}

	s.mu.Lock()
	reply := s.reply
	s.reply = nil
	s.mu.Unlock()
	out := m.(*proto.EmitBatchResponse)
	out.Results = reply.Results
	out.PackedResults = reply.PackedResults

	return nil
}

func (m *mockBatchTransport) NewStream(ctx context.Context, _ *grpc.StreamDesc, method string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	if !m.enableStream || method != proto.Subjects_EmitStream_FullMethodName {
		return nil, status.Error(codes.Unimplemented, method)
	}

	m.streamOpens.Add(1)

	return &mockEmitStream{
		ctx:    ctx,
		parent: m,
	}, nil
}

func (m *mockBatchTransport) Invoke(ctx context.Context, method string, in, out any, _ ...grpc.CallOption) error {
	switch method {
	case proto.Subjects_Emit_FullMethodName:
		n := m.unaryCalls.Add(1)
		ev := in.(*proto.Event)
		if n == 1 && m.firstEntered != nil {
			close(m.firstEntered)
			select {
			case <-m.releaseFirst:
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		if ev.Subject == m.failSubject {
			return status.Error(codes.InvalidArgument, "bad subject")
		}

		pos := out.(*proto.Position)
		pos.Subject = ev.Subject
		pos.Sequence = m.seq.Add(1)

		return nil

	case proto.Subjects_EmitBatch_FullMethodName:
		m.batchCalls.Add(1)
		if m.unimpl {
			return status.Error(codes.Unimplemented, "EmitBatch unimplemented")
		}

		req := in.(*proto.EmitBatchRequest)
		if n := int64(len(req.Events)); n > m.maxBatchSeen.Load() {
			m.maxBatchSeen.Store(n)
		}

		resp := out.(*proto.EmitBatchResponse)
		resp.Results = make([]*proto.EmitResult, len(req.Events))
		for i, ev := range req.Events {
			if ev.Subject == m.failSubject {
				resp.Results[i] = &proto.EmitResult{
					Code:    uint32(codes.InvalidArgument),
					Message: "bad subject",
				}
				continue
			}

			resp.Results[i] = &proto.EmitResult{
				Position: &proto.Position{
					Subject:  ev.Subject,
					Sequence: m.seq.Add(1),
				},
			}
		}

		return nil
	}

	return status.Error(codes.Unimplemented, method)
}

func TestEmitCoalescesConcurrentCallersIntoEmitBatch(t *testing.T) {
	tr := &mockBatchTransport{
		firstEntered: make(chan struct{}),
		releaseFirst: make(chan struct{}),
		failSubject:  "bad_subject",
	}
	c := New(tr,
		WithBatching(
			BatchConfig{
				MaxBatch:    32,
				MaxWait:     5 * time.Millisecond,
				MaxInFlight: 4,
				MaxPending:  64,
			},
		),
	)
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	// First solo emit occupies inFlight so subsequent concurrent callers coalesce.
	wg.Add(1)
	go func() {
		defer wg.Done()
		pos, err := c.Subject("solo").Emit(ctx, "award", ID("solo1"))
		require.NoError(t, err)
		require.Equal(t, "solo", pos.Subject)
	}()
	<-tr.firstEntered

	const n = 24
	errs := make([]error, n)
	positions := make([]Position, n)
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sub := "s" + strconv.Itoa(idx)
			if idx == 7 {
				sub = "bad_subject"
			}

			positions[idx], errs[idx] = c.Subject(sub).Emit(ctx, "award",
				ID("id"+strconv.Itoa(idx)),
			)
		}(i)
	}

	time.Sleep(15 * time.Millisecond)
	close(tr.releaseFirst)
	wg.Wait()

	require.GreaterOrEqual(t, tr.batchCalls.Load(), int64(1))
	require.Greater(t, tr.maxBatchSeen.Load(), int64(1))
	for i := range n {
		if i == 7 {
			require.True(t, Refused(errs[i]))
			require.Equal(t, ReasonInvalidInput, asSDKError(t, errs[i]).Reason)
			require.Zero(t, positions[i])
			continue
		}

		require.NoError(t, errs[i])
		require.Equal(t, "s"+strconv.Itoa(i), positions[i].Subject)
		require.Positive(t, positions[i].Sequence)
	}
}

func TestEmitBatchFallsBackOnUnimplemented(t *testing.T) {
	tr := &mockBatchTransport{
		firstEntered: make(chan struct{}),
		releaseFirst: make(chan struct{}),
		unimpl:       true,
	}
	c := New(tr,
		WithBatching(
			BatchConfig{
				MaxBatch: 8,
				MaxWait:  2 * time.Millisecond,
			},
		),
	)
	defer c.Close()
	ctx := t.Context()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := c.Subject("first").Emit(ctx, "go", ID("f1"))
		require.NoError(t, err)
	}()
	<-tr.firstEntered

	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			pos, err := c.Subject("sub"+strconv.Itoa(idx)).Emit(ctx, "go",
				ID("id"+strconv.Itoa(idx)),
			)
			require.NoError(t, err)
			require.Positive(t, pos.Sequence)
		}(i)
	}

	time.Sleep(10 * time.Millisecond)
	close(tr.releaseFirst)
	wg.Wait()

	require.Equal(t, modeUnary, c.batcher.transport.Load())
	require.GreaterOrEqual(t, tr.unaryCalls.Load(), int64(7))
}

func TestEmitWithoutBatchingAlwaysUsesUnary(t *testing.T) {
	tr := &mockBatchTransport{}
	c := New(tr, WithoutBatching())
	defer c.Close()

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			pos, err := c.Subject("sub"+strconv.Itoa(idx)).Emit(t.Context(), "go",
				ID("id"+strconv.Itoa(idx)),
			)
			require.NoError(t, err)
			require.Positive(t, pos.Sequence)
		}(i)
	}

	wg.Wait()
	require.Zero(t, tr.batchCalls.Load())
	require.EqualValues(t, 16, tr.unaryCalls.Load())
}

func TestEmitBatchSharedContextCancelsAllWaiters(t *testing.T) {
	tr := &mockBatchTransport{
		firstEntered: make(chan struct{}),
		releaseFirst: make(chan struct{}),
	}
	c := New(tr,
		WithBatching(
			BatchConfig{
				MaxBatch:    64,
				MaxWait:     5 * time.Second, // long linger so waiters stay queued until cancel
				MaxInFlight: 1,
				MaxPending:  32,
			},
		),
	)
	defer c.Close()

	soloCtx, soloCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer soloCancel()

	var soloWG sync.WaitGroup
	soloWG.Add(1)
	go func() {
		defer soloWG.Done()
		_, _ = c.Subject("solo").Emit(soloCtx, "go", ID("s0"))
	}()
	<-tr.firstEntered

	sharedCtx, cancelShared := context.WithCancel(t.Context())
	const n = 12
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = c.Subject("sub"+strconv.Itoa(idx)).Emit(sharedCtx, "go",
				ID("id"+strconv.Itoa(idx)),
			)
		}(i)
	}

	require.Eventually(t,
		func() bool {
			return batchPendingCount(c.batcher) == n
		},
		2*time.Second, time.Millisecond,
	)
	cancelShared()
	wg.Wait()
	for i := range n {
		require.True(t, Refused(errs[i]), "pre-send canceled queued item must be Refused: %v",
			errs[i],
		)
		require.ErrorIs(t, errs[i], context.Canceled)
	}

	close(tr.releaseFirst)
	soloWG.Wait()
	require.Zero(t, batchCancelGroupCount(c.batcher),
		"shared cancelGroup must clean up when callers exit",
	)
}

func TestEmitCoalescesAndReusesPersistentEmitStream(t *testing.T) {
	tr := &mockBatchTransport{
		firstEntered: make(chan struct{}),
		releaseFirst: make(chan struct{}),
		enableStream: true,
		failSubject:  "bad_subject",
	}
	c := New(tr,
		WithBatching(
			BatchConfig{
				MaxBatch:    8,
				MaxWait:     2 * time.Millisecond,
				MaxInFlight: 4,
				MaxPending:  64,
			},
		),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := c.Subject("solo").Emit(ctx, "award", ID("solo"))
		require.NoError(t, err)
	}()
	<-tr.firstEntered

	// Send multiple waves on the same shard to verify stream reuse across frames.
	const n = 32
	errs := make([]error, n)
	positions := make([]Position, n)
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sub := "stream_sub"
			if idx == 5 {
				sub = "bad_subject"
			}

			positions[idx], errs[idx] = c.Subject(sub).Emit(ctx, "award",
				ID("id"+strconv.Itoa(idx)),
			)
		}(i)
	}

	time.Sleep(10 * time.Millisecond)
	close(tr.releaseFirst)
	wg.Wait()

	require.GreaterOrEqual(t, tr.streamFrames.Load(), int64(2))
	require.GreaterOrEqual(t, tr.streamOpens.Load(), int64(1))
	require.Zero(t, tr.batchCalls.Load(),
		"EmitStream should handle batches without falling back to unary EmitBatch",
	)
	for i := range n {
		if i == 5 {
			require.True(t, Refused(errs[i]))
			require.Zero(t, positions[i])
			continue
		}

		require.NoError(t, errs[i])
		require.Equal(t, "stream_sub", positions[i].Subject)
		require.Positive(t, positions[i].Sequence)
	}

	require.NoError(t, c.Close())
	require.NoError(t, c.Close())
	for i := range c.batcher.shards {
		c.batcher.shards[i].mu.Lock()
		require.Empty(t, c.batcher.shards[i].idleStreams)
		require.Nil(t, c.batcher.shards[i].idleTimer)
		c.batcher.shards[i].mu.Unlock()
	}
}

func TestEmitWithConnectionsDistributesAcrossShards(t *testing.T) {
	tr0 := &mockBatchTransport{
		firstEntered: make(chan struct{}),
		releaseFirst: make(chan struct{}),
		enableStream: true,
	}
	tr1 := &mockBatchTransport{enableStream: true}
	c := New(tr0, WithConnections(tr1),
		WithBatching(
			BatchConfig{
				MaxBatch:    4,
				MaxWait:     2 * time.Millisecond,
				MaxInFlight: 8,
				MaxPending:  64,
			},
		),
	)
	defer c.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := c.Subject("solo").Emit(ctx, "award", ID("solo"))
		require.NoError(t, err)
	}()
	<-tr0.firstEntered

	for i := range 32 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := c.Subject("acct_"+strconv.Itoa(idx)).Emit(ctx, "award",
				ID("ev_"+strconv.Itoa(idx)),
			)
			require.NoError(t, err)
		}(i)
	}

	time.Sleep(10 * time.Millisecond)
	close(tr0.releaseFirst)
	wg.Wait()

	require.GreaterOrEqual(t, tr0.streamFrames.Load(), int64(1))
	require.GreaterOrEqual(t, tr1.streamFrames.Load(), int64(1))
}

type authCapturingTransport struct {
	grpc.ClientConnInterface
	onAuth func(string)
}

func (a *authCapturingTransport) Invoke(ctx context.Context, _ string, in, out any, _ ...grpc.CallOption) error {
	if vals := outgoingMetadataValues(ctx, "authorization"); len(vals) > 0 {
		a.onAuth(vals[0])
	}

	if ev, ok := in.(*proto.Event); ok {
		pos := out.(*proto.Position)
		pos.Subject = ev.Subject
		pos.Sequence = 1
	}

	return nil
}

func TestWithCredentialZeroAllocAndOverride(t *testing.T) {
	ctx := t.Context()
	authCfg := callAuth{defaultHeader: "Bearer tok-default"}
	auth, trace := authCfg.batchHeaders(ctx)
	require.Equal(t, "Bearer tok-default", auth)
	require.Empty(t, trace)

	allocs := testing.AllocsPerRun(50,
		func() {
			a, _ := authCfg.batchHeaders(ctx)
			if a == "" {
				t.Fatal("empty auth")
			}
		},
	)
	require.Zero(t, allocs)

	overrideCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer tok-override")
	auth, _ = authCfg.batchHeaders(overrideCtx)
	require.Equal(t, "Bearer tok-override", auth)

	var seenAuth string
	tr := &authCapturingTransport{
		onAuth: func(a string) {
			seenAuth = a
		},
	}
	c := New(tr, WithoutBatching(), WithCredential("tok-default"))
	defer c.Close()

	_, err := c.Subject("acct_1").Emit(ctx, "go", ID("e1"))
	require.NoError(t, err)
	require.Equal(t, "Bearer tok-default", seenAuth)

	_, err = c.Subject("acct_1").Emit(overrideCtx, "go", ID("e2"))
	require.NoError(t, err)
	require.Equal(t, "Bearer tok-override", seenAuth)
}

func TestScalarValidationAndJSONRoundTrip(t *testing.T) {
	maxStr := strings.Repeat("a", maxStringBytes)
	t1 := time.Date(2026, 12, 17, 17, 30, 0, 123456789, time.FixedZone("CET", 3600))
	tMin := time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)

	cases := []struct {
		name   string
		scalar Scalar
		want   string
	}{
		{"bool_true", Bool(true), "true"},
		{"bool_false", Bool(false), "false"},
		{"int_min", Int(math.MinInt64), "-9223372036854775808"},
		{"int_max", Int(math.MaxInt64), "9223372036854775807"},
		{"string_utf8", String("vip 世界"), "vip 世界"},
		{"string_empty", String(""), ""},
		{"string_max", String(maxStr), maxStr},
		{"decimal_neg", Decimal(-5, 2), "-0.05"},
		{"amount_gold", Amount(1250, 2, "GOLD"), "12.50 GOLD"},
		{"amount_zero", Amount(0, 0, "USD"), "0 USD"},
		{"time_zone_norm", Time(t1), t1.UTC().Format(time.RFC3339Nano)},
		{"time_min", Time(tMin), tMin.Format(time.RFC3339Nano)},
		{"duration_neg", Duration(-13 * time.Second), "-13s"},
	}

	for _, tc := range cases {
		t.Run(tc.name,
			func(t *testing.T) {
				require.True(t, tc.scalar.Valid())
				require.Equal(t, tc.want, tc.scalar.String())

				wire, err := encodeScalar(nil, tc.scalar)
				require.NoError(t, err)
				decoded, err := decodeScalar(wire)
				require.NoError(t, err)
				require.True(t, tc.scalar.Equal(decoded))

				rawJSON, err := json.Marshal(tc.scalar)
				require.NoError(t, err)
				var fromJSON Scalar
				require.NoError(t, json.Unmarshal(rawJSON, &fromJSON))
				require.True(t, tc.scalar.Equal(fromJSON))
			},
		)
	}

	invalid := []Scalar{
		{},
		String(string([]byte{0xff, 0xfe})),
		String(strings.Repeat("x", maxStringBytes+1)),
		Decimal(1, 10),
		Amount(-1, 2, "GOLD"),
		Amount(1, 10, "GOLD"),
		Amount(1, 2, ""),
		Amount(1, 2, "bad unit!"),
		Time(time.Date(0, 12, 31, 23, 59, 59, 0, time.UTC)),
		Time(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)),
	}
	for i, bad := range invalid {
		require.False(t, bad.Valid(), "case %d should be invalid", i)
		_, err := encodeScalar(nil, bad)
		require.Error(t, err, "case %d should fail encode", i)
	}
}

func TestConnectValidationAndTLS(t *testing.T) {
	ctx := t.Context()
	const secret = "secret-bearer-token-do-not-echo"

	_, err := Connect(nil,
		Config{
			Endpoint:   "puls.example.com",
			Credential: secret,
		},
	)
	require.Error(t, err)
	require.NotContains(t, err.Error(), secret)

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = Connect(canceledCtx,
		Config{
			Endpoint:   "puls.example.com",
			Credential: secret,
		},
	)
	require.ErrorIs(t, err, context.Canceled)

	badConfigs := []Config{
		{Credential: secret},
		{Endpoint: "puls.example.com"},
		{
			Endpoint:   "puls.example.com",
			Credential: "has space",
		},
		{
			Endpoint:   "puls.example.com",
			Credential: secret,
			Insecure:   true,
		},
		{
			Endpoint:   "http://puls.example.com",
			Credential: secret,
		},
		{
			Endpoint:   "http://10.0.0.5:7447",
			Credential: secret,
		},
		{
			Endpoint:   "https://127.0.0.1:7447",
			Credential: secret,
			Insecure:   true,
		},
		{
			Endpoint:   "https://127.0.0.1:7447",
			Port:       "9999",
			Credential: secret,
		},
		{
			Endpoint:   "https://puls.example.com/path",
			Credential: secret,
		},
		{
			Endpoint:   "https://user:pass@puls.example.com",
			Credential: secret,
		},
		{
			Endpoint:   "puls.example.com:443",
			Credential: secret,
		},
		{
			Endpoint:   "puls.example.com",
			Port:       "0",
			Credential: secret,
		},
		{
			Endpoint:   "puls.example.com",
			Port:       "70000",
			Credential: secret,
		},
		{
			Endpoint:   "puls.example.com",
			Port:       "+443",
			Credential: secret,
		},
		{
			Endpoint:   "puls.example.com",
			Port:       "0443",
			Credential: secret,
		},
		{
			Endpoint:   "puls.example.com\x00",
			Credential: secret,
		},
		{
			Endpoint:   strings.Repeat("a", maxEndpointBytes+1),
			Credential: secret,
		},
		{
			Endpoint:   "[::1",
			Port:       "7447",
			Credential: secret,
			Insecure:   true,
		},
		{
			Endpoint:   "puls.example.com]",
			Credential: secret,
		},
		{
			Endpoint:   "[not-an-ip]",
			Credential: secret,
		},
		{
			Endpoint:    "127.0.0.1",
			Port:        "7447",
			Credential:  secret,
			Insecure:    true,
			Connections: -1,
		},
		{
			Endpoint:    "127.0.0.1",
			Port:        "7447",
			Credential:  secret,
			Insecure:    true,
			Connections: maxConnections + 1,
		},
	}
	for i, cfg := range badConfigs {
		_, err := Connect(ctx, cfg)
		require.Error(t, err, "config %d should fail", i)
		require.NotContains(t, err.Error(), secret)
	}

	// Case-insensitive loopback localhost is accepted for explicit insecure dev mode.
	localConn, err := Connect(ctx,
		Config{
			Endpoint:   "LOCALHOST",
			Port:       "7447",
			Credential: secret,
			Insecure:   true,
		},
	)
	require.NoError(t, err)
	require.NoError(t, localConn.Close())

	// Default port 443 over TLS on bare hostname constructs cleanly.
	remoteConn, err := Connect(ctx,
		Config{
			Endpoint:   "puls.example.com",
			Credential: secret,
		},
	)
	require.NoError(t, err)
	require.NoError(t, remoteConn.Close())
	require.NoError(t, remoteConn.Close())

	// Real loopback TLS server with custom root CA.
	cert, pool := selfSignedLocalhostCert(t)
	srv := grpc.NewServer(grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	mock := newLoopbackSubjectsServer(secret)
	proto.RegisterSubjectsServer(srv, mock)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)

	_, port, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)

	tlsConn, err := Connect(ctx,
		Config{
			Endpoint:   "127.0.0.1",
			Port:       port,
			Credential: secret,
			TLS:        &tls.Config{RootCAs: pool},
		},
	)
	require.NoError(t, err)
	t.Cleanup(
		func() {
			require.NoError(t, tlsConn.Close())
		},
	)

	pos, err := tlsConn.Subject("player_1").Emit(ctx, "match_won", Input{"points": Int(10)})
	require.NoError(t, err)
	require.Equal(t,
		Position{
			Subject:  "player_1",
			Sequence: 1,
		},
		pos,
	)

	view, err := tlsConn.Subject("player_1").Read(ctx, "profile", After(pos))
	require.NoError(t, err)
	xp, ok := view.Int("xp")
	require.True(t, ok)
	require.Equal(t, int64(10), xp)

	// Multi-connection Connect opens and closes N owned channels cleanly.
	multiConn, err := Connect(ctx,
		Config{
			Endpoint:    "127.0.0.1",
			Port:        port,
			Credential:  secret,
			TLS:         &tls.Config{RootCAs: pool},
			Connections: 4,
		},
	)
	require.NoError(t, err)
	require.Len(t, multiConn.owned, 4)
	require.Len(t, multiConn.rpcs, 4)
	pos2, err := multiConn.Subject("player_2").Emit(ctx, "match_won", Input{"points": Int(5)})
	require.NoError(t, err)
	require.Equal(t,
		Position{
			Subject:  "player_2",
			Sequence: 2,
		},
		pos2,
	)
	view2, err := multiConn.Subject("player_2").Read(ctx, "profile", After(pos2))
	require.NoError(t, err)
	xp2, ok := view2.Int("xp")
	require.True(t, ok)
	require.Equal(t, int64(10), xp2)
	require.NoError(t, multiConn.Close())
	require.NoError(t, multiConn.Close())
}

type loopbackSubjectsServer struct {
	proto.UnimplementedSubjectsServer
	wantAuth string
	mu       sync.Mutex
	seq      uint64
	emits    []*proto.Event
	reads    []*proto.ReadRequest
	nextRead func(*proto.ReadRequest) (*proto.View, error)
	nextEmit func(*proto.Event) (*proto.Position, error)
}

func newLoopbackSubjectsServer(token string) *loopbackSubjectsServer {
	return &loopbackSubjectsServer{wantAuth: "Bearer " + token}
}

func (s *loopbackSubjectsServer) Emit(ctx context.Context, ev *proto.Event) (*proto.Position, error) {
	if err := s.checkAuth(ctx); err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.emits = append(s.emits, ev)
	custom := s.nextEmit
	if custom == nil {
		s.seq++
		seq := s.seq
		s.mu.Unlock()

		return &proto.Position{
			Subject:  ev.Subject,
			Sequence: seq,
		}, nil
	}

	s.mu.Unlock()

	return custom(ev)
}

func (s *loopbackSubjectsServer) Read(ctx context.Context, q *proto.ReadRequest) (*proto.View, error) {
	if err := s.checkAuth(ctx); err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.reads = append(s.reads, q)
	custom := s.nextRead
	seq := s.seq
	s.mu.Unlock()
	if custom != nil {
		return custom(q)
	}

	raw, err := encodeMapInput(Input{"xp": Int(10)})
	if err != nil {
		return nil, err
	}

	return &proto.View{
		Values: raw,
		Applied: &proto.Position{
			Subject:  q.Subject,
			Sequence: seq,
		},
	}, nil
}

func (s *loopbackSubjectsServer) checkAuth(ctx context.Context) error {
	vals := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(vals) != 1 || vals[0] != s.wantAuth {
		return status.Error(codes.Unauthenticated, "authorization required")
	}

	return nil
}

func TestEndToEndEmitReadAndFailureClassification(t *testing.T) {
	const token = "loopback-sdk-test-token"
	mock := newLoopbackSubjectsServer(token)
	srv := grpc.NewServer()
	proto.RegisterSubjectsServer(srv, mock)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)

	_, port, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)

	ctx := t.Context()
	conn, err := Connect(ctx,
		Config{
			Endpoint:   "127.0.0.1",
			Port:       port,
			Credential: token,
			Insecure:   true,
		},
	)
	require.NoError(t, err)
	t.Cleanup(
		func() {
			require.NoError(t, conn.Close())
		},
	)

	// 1. Emit without input (auto-generated valid ID) and with explicit ID + all 7 scalars.
	p1 := conn.Subject("player_one")
	p2 := conn.Subject("player_two")

	pos1, err := p1.Emit(ctx, "login")
	require.NoError(t, err)
	require.Equal(t,
		Position{
			Subject:  "player_one",
			Sequence: 1,
		},
		pos1,
	)

	now := time.Date(2026, 6, 15, 12, 0, 0, 500, time.UTC)
	fullInput := Input{
		"b":   Bool(true),
		"i":   Int(42),
		"s":   String("eu"),
		"d":   Decimal(125, 2),
		"a":   Amount(999, 2, "USD"),
		"t":   Time(now),
		"dur": Duration(5 * time.Second),
	}
	pos2, err := p2.Emit(ctx, "checkout", fullInput, ID("order_98765"))
	require.NoError(t, err)
	require.Equal(t,
		Position{
			Subject:  "player_two",
			Sequence: 2,
		},
		pos2,
	)

	mock.mu.Lock()
	require.Len(t, mock.emits, 2)
	require.True(t, validCode(mock.emits[0].Id), "auto-generated ID must satisfy validCode: %q",
		mock.emits[0].Id,
	)
	require.Equal(t, "order_98765", mock.emits[1].Id)
	mock.mu.Unlock()

	// 2. Read returning all 7 scalars via packed_values and typed View getters.
	packed, err := encodePackedInputInto(nil, fullInput)
	require.NoError(t, err)
	mock.mu.Lock()
	mock.nextRead = func(q *proto.ReadRequest) (*proto.View, error) {
		return &proto.View{
			PackedValues: packed,
			Applied: &proto.Position{
				Subject:  q.Subject,
				Sequence: 2,
			},
		}, nil
	}
	mock.mu.Unlock()

	view, err := p2.Read(ctx, "profile", Input{"region": String("eu")}, After(pos2))
	require.NoError(t, err)
	require.Equal(t, pos2, view.Applied())
	require.Equal(t, 7, view.Len())

	bVal, ok := view.Bool("b")
	require.True(t, ok)
	require.True(t, bVal)
	iVal, ok := view.Int("i")
	require.True(t, ok)
	require.Equal(t, int64(42), iVal)
	sVal, ok := view.String("s")
	require.True(t, ok)
	require.Equal(t, "eu", sVal)
	dVal, ok := view.Decimal("d")
	require.True(t, ok)
	require.Equal(t,
		DecimalValue{
			Coeff: 125,
			Scale: 2,
		},
		dVal,
	)
	aVal, ok := view.Amount("a")
	require.True(t, ok)
	require.Equal(t,
		AmountValue{
			Coeff: 999,
			Scale: 2,
			Unit:  "USD",
		},
		aVal,
	)
	tVal, ok := view.Time("t")
	require.True(t, ok)
	require.Equal(t, now, tVal)
	durVal, ok := view.Duration("dur")
	require.True(t, ok)
	require.Equal(t, 5*time.Second, durVal)

	// Wrong kind and missing field return ok == false without coercion.
	_, ok = view.Int("s")
	require.False(t, ok)
	_, ok = view.String("missing")
	require.False(t, ok)

	// Values() returns a detached copy; mutating it does not affect View.
	vals := view.Values()
	vals["i"] = Int(999)
	still, ok := view.Int("i")
	require.True(t, ok)
	require.Equal(t, int64(42), still)

	seen := 0
	for range view.Fields() {
		seen++
	}

	require.Equal(t, 7, seen)

	// Untouched subject (Applied.Sequence == 0) is valid for unfenced Read.
	mock.mu.Lock()
	mock.nextRead = func(q *proto.ReadRequest) (*proto.View, error) {
		return &proto.View{
			Applied: &proto.Position{
				Subject:  q.Subject,
				Sequence: 0,
			},
		}, nil
	}
	mock.mu.Unlock()
	emptyView, err := p1.Read(ctx, "profile")
	require.NoError(t, err)
	require.Equal(t, 0, emptyView.Len())
	require.Equal(t,
		Position{
			Subject:  "player_one",
			Sequence: 0,
		},
		emptyView.Applied(),
	)

	// 3. Local validation failures never reach the server and classify as Refused.
	mock.mu.Lock()
	emitsBefore := len(mock.emits)
	readsBefore := len(mock.reads)
	mock.mu.Unlock()

	_, err = conn.Subject("BAD SUBJECT").Emit(ctx, "login")
	require.True(t, Refused(err))
	_, err = p1.Emit(ctx, "BAD_EVENT")
	require.True(t, Refused(err))
	_, err = p1.Emit(ctx, "login", ID("BAD-ID"))
	require.True(t, Refused(err))
	_, err = p1.Emit(ctx, "login", Input{"x": Int(1)}, Input{"y": Int(2)})
	require.True(t, Refused(err))
	_, err = p1.Emit(ctx, "login", ID("one"), ID("two"))
	require.True(t, Refused(err))
	_, err = p1.Emit(ctx, "login", Input{"BAD_KEY": Int(1)})
	require.True(t, Refused(err))
	_, err = p1.Emit(ctx, "login", Input{"x": Decimal(1, 10)})
	require.True(t, Refused(err))
	_, err = p1.Emit(nil, "login")
	require.True(t, Refused(err))

	_, err = p1.Read(ctx, "profile", After(pos2)) // cross-subject fence
	require.Error(t, err)
	_, err = p1.Read(ctx, "profile",
		After(
			Position{
				Subject:  "player_one",
				Sequence: 0,
			},
		),
	)
	require.Error(t, err)
	_, err = p1.Read(ctx, "profile", Input{"a": Int(1)}, Input{"b": Int(2)})
	require.Error(t, err)

	mock.mu.Lock()
	require.Equal(t, emitsBefore, len(mock.emits), "local validation must not call server Emit")
	require.Equal(t, readsBefore, len(mock.reads), "local validation must not call server Read")
	mock.mu.Unlock()

	// 4. Server error classification: Refused vs Unknown on Emit, Protocol on malformed replies.
	for _, tc := range []struct {
		code    codes.Code
		reason  Reason
		refused bool
		unknown bool
	}{
		{codes.InvalidArgument, ReasonInvalidInput, true, false},
		{codes.Unauthenticated, ReasonUnauthenticated, true, false},
		{codes.PermissionDenied, ReasonPermissionDenied, true, false},
		{codes.ResourceExhausted, ReasonOverloaded, true, false},
		{codes.Unavailable, ReasonUnavailable, false, true},
		{codes.Internal, ReasonInternal, false, true},
	} {
		mock.mu.Lock()
		mock.nextEmit = func(*proto.Event) (*proto.Position, error) {
			return nil, status.Error(tc.code, "server reply")
		}
		mock.mu.Unlock()

		_, err := p1.Emit(ctx, "login")
		require.Equal(t, tc.refused, Refused(err), "code=%v err=%v", tc.code, err)
		require.Equal(t, tc.unknown, Unknown(err), "code=%v err=%v", tc.code, err)
		require.Equal(t, tc.reason, asSDKError(t, err).Reason)
	}

	// Malformed Emit position (zero sequence or mismatched subject) -> Unknown + ReasonProtocol.
	mock.mu.Lock()
	mock.nextEmit = func(*proto.Event) (*proto.Position, error) {
		return &proto.Position{
			Subject:  "wrong_subject",
			Sequence: 5,
		}, nil
	}
	mock.mu.Unlock()
	_, err = p1.Emit(ctx, "login")
	require.True(t, Unknown(err))
	require.Equal(t, ReasonProtocol, asSDKError(t, err).Reason)

	// Malformed Read replies -> ReasonProtocol.
	mock.mu.Lock()
	mock.nextRead = func(*proto.ReadRequest) (*proto.View, error) {
		return &proto.View{Applied: &proto.Position{
			Subject:  "player_one",
			Sequence: 1,
		}}, nil
	}
	mock.mu.Unlock()
	_, err = p1.Read(ctx, "profile",
		After(
			Position{
				Subject:  "player_one",
				Sequence: 5,
			},
		),
	)
	require.Equal(t, ReasonProtocol, asSDKError(t, err).Reason)

	// Duplicate keys in packed_values are rejected as ReasonProtocol.
	dupFrame := []byte{2, 1, 'x', 17, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 'x', 17, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0}
	mock.mu.Lock()
	mock.nextRead = func(q *proto.ReadRequest) (*proto.View, error) {
		return &proto.View{
			PackedValues: dupFrame,
			Applied: &proto.Position{
				Subject:  q.Subject,
				Sequence: 1,
			},
		}, nil
	}
	mock.mu.Unlock()
	_, err = p1.Read(ctx, "profile")
	require.Equal(t, ReasonProtocol, asSDKError(t, err).Reason)
}

func selfSignedLocalhostCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	parsed, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	pool := x509.NewCertPool()
	pool.AddCert(parsed)

	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        parsed,
	}, pool
}

func TestCloseRefusesPendingAndPreventsPostCloseLeaks(t *testing.T) {
	tr := &mockBatchTransport{
		firstEntered: make(chan struct{}),
		releaseFirst: make(chan struct{}),
		enableStream: true,
	}
	c := New(tr,
		WithBatching(
			BatchConfig{
				MaxBatch:    64,
				MaxWait:     5 * time.Second,
				MaxInFlight: 1,
				MaxPending:  32,
			},
		),
	)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var soloWG sync.WaitGroup
	soloWG.Add(1)
	go func() {
		defer soloWG.Done()
		_, _ = c.Subject("solo").Emit(ctx, "go", ID("s0"))
	}()
	<-tr.firstEntered

	const n = 6
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = c.Subject("sub"+strconv.Itoa(idx)).Emit(ctx, "go",
				ID("q"+strconv.Itoa(idx)),
			)
		}(i)
	}

	require.Eventually(t,
		func() bool {
			return batchPendingCount(c.batcher) == n
		},
		2*time.Second, time.Millisecond,
	)

	require.NoError(t, c.Close())
	wg.Wait()
	for i := range n {
		require.True(t, Refused(errs[i]), "queued emit closed before send must be Refused: %v",
			errs[i],
		)
		require.Equal(t, ReasonUnavailable, asSDKError(t, errs[i]).Reason)
	}

	close(tr.releaseFirst)
	soloWG.Wait()

	// Subsequent Emit and Read fail fast without reaching transport.
	_, err := c.Subject("sub0").Emit(ctx, "go")
	require.True(t, Refused(err))
	_, err = c.Subject("sub0").Read(ctx, "profile")
	require.Equal(t, ReasonUnavailable, asSDKError(t, err).Reason)

	for i := range c.batcher.shards {
		sh := &c.batcher.shards[i]
		sh.mu.Lock()
		require.Empty(t, sh.pending)
		require.Nil(t, sh.timer)
		require.Empty(t, sh.idleStreams)
		require.Nil(t, sh.idleTimer)
		sh.mu.Unlock()
	}
}

func TestEmitBatchRespectsByteBudget(t *testing.T) {
	tr := &mockBatchTransport{
		firstEntered: make(chan struct{}),
		releaseFirst: make(chan struct{}),
		enableStream: true,
	}
	c := New(tr,
		WithBatching(
			BatchConfig{
				MaxBatch:    64,
				MaxWait:     100 * time.Millisecond,
				MaxInFlight: 1,
				MaxPending:  32,
			},
		),
	)
	defer c.Close()

	// Build a ~200 KiB payload (50 fields * 4000 bytes) so 8 concurrent events
	// exceed the 1 MiB maxBatchBytes budget and must split across multiple frames.
	chunk := strings.Repeat("x", 4000)
	bigInput := make(Input, 50)
	for i := range 50 {
		bigInput["f_"+strconv.Itoa(i)] = String(chunk)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := c.Subject("big_sub").Emit(ctx, "go", ID("solo"))
		require.NoError(t, err)
	}()
	<-tr.firstEntered

	const n = 8
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = c.Subject("big_sub").Emit(ctx, "big", bigInput,
				ID("b"+strconv.Itoa(idx)),
			)
		}(i)
	}

	require.Eventually(t,
		func() bool {
			return c.batcher.queued.Load() == n
		},
		2*time.Second, 2*time.Millisecond,
	)
	close(tr.releaseFirst)
	wg.Wait()

	for i := range n {
		require.NoError(t, errs[i])
	}

	require.GreaterOrEqual(t, tr.streamFrames.Load(), int64(2),
		"large events must split across frames to stay within maxBatchBytes",
	)
	require.Less(t, tr.maxBatchSeen.Load(), int64(n))
}

func TestConnectIgnoresAmbientAuthorizationHeader(t *testing.T) {
	const token = "authoritative-conn-token"
	mock := newLoopbackSubjectsServer(token)
	srv := grpc.NewServer()
	proto.RegisterSubjectsServer(srv, mock)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)

	_, port, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)

	conn, err := Connect(t.Context(),
		Config{
			Endpoint:   "127.0.0.1",
			Port:       port,
			Credential: token,
			Insecure:   true,
		},
	)
	require.NoError(t, err)
	t.Cleanup(
		func() {
			require.NoError(t, conn.Close())
		},
	)

	ambientCtx := metadata.AppendToOutgoingContext(t.Context(), "authorization",
		"Bearer foreign-token",
	)
	pos, err := conn.Subject("player_a").Emit(ambientCtx, "login")
	require.NoError(t, err)
	require.Positive(t, pos.Sequence)

	view, err := conn.Subject("player_a").Read(ambientCtx, "profile", After(pos))
	require.NoError(t, err)
	xp, ok := view.Int("xp")
	require.True(t, ok)
	require.Equal(t, int64(10), xp)
}

func TestInvalidInputFailsBeforePermitWaitAndInFlightCancelIsUnknown(t *testing.T) {
	transport := &blockedEmit{
		entered: make(chan string, 2),
		release: make(chan struct{}),
	}
	c := New(transport, WithBatching(BatchConfig{MaxPending: 1}))
	defer c.Close()

	inFlightCtx, cancelInFlight := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := c.Subject("a").Emit(inFlightCtx, "go", ID("one"))
		done <- err
	}()
	require.Equal(t, "a", <-transport.entered)

	// Invalid input fails immediately as ReasonInvalidInput even while permits are exhausted.
	shortCtx, cancelShort := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancelShort()
	_, err := c.Subject("b").Emit(shortCtx, "go", Input{"bad": Decimal(1, 10)})
	require.True(t, Refused(err))
	require.Equal(t, ReasonInvalidInput, asSDKError(t, err).Reason)

	// Canceling an Emit already inside transport must classify as Unknown.
	cancelInFlight()
	inFlightErr := <-done
	require.True(t, Unknown(inFlightErr), "in-flight cancel must be Unknown: %v", inFlightErr)
	require.ErrorIs(t, inFlightErr, context.Canceled)
	close(transport.release)
}

func TestNilSafetyAmbiguousWireAndSanitizedErrors(t *testing.T) {
	// Nil handles and New(nil) never panic.
	var nilConn *Conn
	require.NoError(t, nilConn.Close())
	var nilSub *Subject
	require.Empty(t, nilSub.ID())
	_, err := nilSub.Emit(t.Context(), "go")
	require.True(t, Refused(err))
	_, err = nilSub.Read(t.Context(), "profile")
	require.Error(t, err)

	nilWrapped := New(nil)
	defer nilWrapped.Close()
	require.Equal(t, "player_1", nilWrapped.Subject("player_1").ID())
	_, err = nilWrapped.Subject("player_1").Emit(t.Context(), "go")
	require.True(t, Refused(err))
	_, err = nilWrapped.Subject("player_1").Read(t.Context(), "profile")
	require.Error(t, err)

	var nilScalar *Scalar
	require.Error(t, nilScalar.UnmarshalJSON([]byte(`1`)))

	// Ambiguous Read answer with both PackedValues and Values is rejected as ReasonProtocol.
	packed, err := encodePackedInputInto(nil, Input{"xp": Int(1)})
	require.NoError(t, err)
	rawMap, err := encodeMapInput(Input{"xp": Int(1)})
	require.NoError(t, err)
	_, err = decodeView("player_1", Position{},
		&proto.View{
			PackedValues: packed,
			Values:       rawMap,
			Applied: &proto.Position{
				Subject:  "player_1",
				Sequence: 1,
			},
		},
	)
	require.Equal(t, ReasonProtocol, asSDKError(t, err).Reason)

	// Oversized remote error messages containing control bytes are sanitized and bounded.
	nasty := "line1\r\nline2\x00" + strings.Repeat("A", 1000)
	classified := classifyCode("emit", codes.InvalidArgument, nasty)
	require.LessOrEqual(t, len(classified.Message), maxErrorMessageBytes)
	require.NotContains(t, classified.Message, "\n")
	require.NotContains(t, classified.Message, "\r")
	require.NotContains(t, classified.Message, "\x00")
}

type eofSendStream struct {
	grpc.ClientStream
	ctx     context.Context
	recvErr error
}

func (s *eofSendStream) Context() context.Context {
	return s.ctx
}

func (s *eofSendStream) SendMsg(any) error {
	return io.EOF
}

func (s *eofSendStream) RecvMsg(any) error {
	return s.recvErr
}

type eofSendTransport struct {
	grpc.ClientConnInterface
	firstEntered chan struct{}
	releaseFirst chan struct{}
	unaryCalls   atomic.Int64
	streamErr    error
}

func (e *eofSendTransport) NewStream(ctx context.Context, _ *grpc.StreamDesc, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	return &eofSendStream{
		ctx:     ctx,
		recvErr: e.streamErr,
	}, nil
}

func (e *eofSendTransport) Invoke(ctx context.Context, _ string, in, out any, _ ...grpc.CallOption) error {
	n := e.unaryCalls.Add(1)
	ev := in.(*proto.Event)
	if n == 1 && e.firstEntered != nil {
		close(e.firstEntered)
		select {
		case <-e.releaseFirst:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	pos := out.(*proto.Position)
	pos.Subject = ev.Subject
	pos.Sequence = uint64(n)

	return nil
}

func TestStreamSendEOFSurfacesRealStatus(t *testing.T) {
	tr := &eofSendTransport{
		firstEntered: make(chan struct{}),
		releaseFirst: make(chan struct{}),
		streamErr:    status.Error(codes.Unauthenticated, "expired credential"),
	}
	c := New(tr,
		WithBatching(
			BatchConfig{
				MaxBatch:    8,
				MaxWait:     2 * time.Millisecond,
				MaxInFlight: 2,
				MaxPending:  32,
			},
		),
	)
	defer c.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var solo sync.WaitGroup
	solo.Add(1)
	go func() {
		defer solo.Done()
		_, _ = c.Subject("solo").Emit(ctx, "go", ID("solo"))
	}()
	<-tr.firstEntered

	const n = 4
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = c.Subject("same_sub").Emit(ctx, "go", ID("id"+strconv.Itoa(idx)))
		}(i)
	}

	time.Sleep(10 * time.Millisecond)
	close(tr.releaseFirst)
	wg.Wait()
	solo.Wait()

	for i := range n {
		require.True(t, Refused(errs[i]),
			"Send io.EOF + RecvMsg Unauthenticated must classify as Refused: %v", errs[i],
		)
		require.Equal(t, ReasonUnauthenticated, asSDKError(t, errs[i]).Reason)
	}
}

type streamingLoopbackServer struct {
	loopbackSubjectsServer
	streamFrames atomic.Int64
}

func (s *streamingLoopbackServer) EmitStream(stream grpc.BidiStreamingServer[proto.EmitBatchRequest, proto.EmitBatchResponse]) error {
	if err := s.checkAuth(stream.Context()); err != nil {
		return err
	}

	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return err
		}

		s.streamFrames.Add(1)
		packed := req.GetPackedEvents()
		events, err := proto.DecodePackedEventsInto(packed, nil)
		if err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}

		resBuf := proto.AppendPackedResultsHeader(nil, len(events))
		s.mu.Lock()
		for range events {
			s.seq++
			resBuf = proto.AppendPackedResultOK(resBuf, s.seq)
		}

		s.mu.Unlock()
		if err := stream.Send(&proto.EmitBatchResponse{PackedResults: resBuf}); err != nil {
			return err
		}
	}
}

func TestRealGRPCConcurrentEmitStreamAndFallback(t *testing.T) {
	const token = "real-http2-sdk-token"
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Part 1: Real HTTP/2 server where EmitStream + EmitBatch are Unimplemented -> fallback to unary Emit.
	unaryOnly := newLoopbackSubjectsServer(token)
	srv1 := grpc.NewServer()
	proto.RegisterSubjectsServer(srv1, unaryOnly)
	ln1, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	go srv1.Serve(ln1)
	t.Cleanup(srv1.Stop)

	_, port1, err := net.SplitHostPort(ln1.Addr().String())
	require.NoError(t, err)
	c1, err := Connect(ctx,
		Config{
			Endpoint:   "127.0.0.1",
			Port:       port1,
			Credential: token,
			Insecure:   true,
			Batch: BatchConfig{
				MaxBatch:    8,
				MaxWait:     time.Millisecond,
				MaxInFlight: 4,
				MaxPending:  64,
			},
		},
	)
	require.NoError(t, err)
	t.Cleanup(
		func() {
			require.NoError(t, c1.Close())
		},
	)

	var wg1 sync.WaitGroup
	errs1 := make([]error, 32)
	for i := range 32 {
		wg1.Add(1)
		go func(idx int) {
			defer wg1.Done()
			pos, emitErr := c1.Subject("p_"+strconv.Itoa(idx%4)).Emit(ctx, "win",
				Input{"n": Int(int64(idx))},
			)
			if emitErr == nil && pos.Sequence == 0 {
				emitErr = errors.New("zero sequence")
			}

			errs1[idx] = emitErr
		}(i)
	}

	wg1.Wait()
	for i, e := range errs1 {
		require.NoError(t, e, "caller %d failed during real HTTP/2 fallback", i)
	}

	// Part 2: Real HTTP/2 server with EmitStream + PerRPCCredentials under 64 concurrent callers.
	streamSrv := &streamingLoopbackServer{loopbackSubjectsServer: *newLoopbackSubjectsServer(token)}
	srv2 := grpc.NewServer()
	proto.RegisterSubjectsServer(srv2, streamSrv)
	ln2, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	go srv2.Serve(ln2)
	t.Cleanup(srv2.Stop)

	_, port2, err := net.SplitHostPort(ln2.Addr().String())
	require.NoError(t, err)
	c2, err := Connect(ctx,
		Config{
			Endpoint:   "127.0.0.1",
			Port:       port2,
			Credential: token,
			Insecure:   true,
			Batch: BatchConfig{
				MaxBatch:    16,
				MaxWait:     2 * time.Millisecond,
				MaxInFlight: 4,
				MaxPending:  128,
			},
		},
	)
	require.NoError(t, err)

	var wg2 sync.WaitGroup
	errs2 := make([]error, 64)
	for i := range 64 {
		wg2.Add(1)
		go func(idx int) {
			defer wg2.Done()
			sub := c2.Subject("player_" + strconv.Itoa(idx%8))
			pos, emitErr := sub.Emit(ctx, "win", Input{"points": Int(int64(idx))})
			if emitErr != nil {
				errs2[idx] = emitErr

				return
			}

			view, readErr := sub.Read(ctx, "profile", After(pos))
			if readErr != nil {
				errs2[idx] = readErr

				return
			}

			if _, ok := view.Int("xp"); !ok {
				errs2[idx] = errors.New("missing xp")
			}
		}(i)
	}

	wg2.Wait()
	for i, e := range errs2 {
		require.NoError(t, e, "concurrent caller %d failed", i)
	}

	require.GreaterOrEqual(t, streamSrv.streamFrames.Load(), int64(1),
		"concurrent Connect callers must coalesce onto real HTTP/2 EmitStream",
	)
	require.NoError(t, c2.Close())
}

func TestCancelGroupChurnHasNoDeadlockOrLeak(t *testing.T) {
	tr := &mockBatchTransport{enableStream: true}
	c := New(tr,
		WithBatching(
			BatchConfig{
				MaxBatch:    64,
				MaxWait:     5 * time.Millisecond,
				MaxInFlight: 2,
				MaxPending:  64,
			},
		),
	)
	defer c.Close()

	for round := range 40 {
		sharedCtx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if idx == 3 {
					cancel()
				}

				_, _ = c.Subject("churn_sub").Emit(sharedCtx, "go",
					ID("r"+strconv.Itoa(round)+"_"+strconv.Itoa(idx)),
				)
			}(i)
		}

		cancel()
		wg.Wait()
	}

	require.Zero(t, batchCancelGroupCount(c.batcher))
}
