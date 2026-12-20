package puls

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type scalarConformanceFixture struct {
	Version int                   `json:"version"`
	Valid   []validScalarVector   `json:"valid"`
	Invalid []invalidScalarVector `json:"invalid"`
}

type validScalarVector struct {
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	Bool        bool   `json:"bool"`
	Int         int64  `json:"int"`
	String      string `json:"string"`
	Coeff       int64  `json:"coeff"`
	Scale       uint8  `json:"scale"`
	Unit        string `json:"unit"`
	UnixSeconds int64  `json:"unix_seconds"`
	Nanosecond  int64  `json:"nanosecond"`
	DurationNS  int64  `json:"duration_ns"`
	Hex         string `json:"hex"`
}

type invalidScalarVector struct {
	Name string `json:"name"`
	Hex  string `json:"hex"`
}

// TestScalarV1Conformance verifies byte-for-byte parity against the shared
// cross-language conformance/scalars-v1.json golden vectors.
func TestScalarV1Conformance(t *testing.T) {
	path := filepath.Join("..", "conformance", "scalars-v1.json")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	var fixture scalarConformanceFixture
	require.NoError(t, json.Unmarshal(raw, &fixture))
	require.Equal(t, 1, fixture.Version)
	require.NotEmpty(t, fixture.Valid)
	require.NotEmpty(t, fixture.Invalid)

	for _, tc := range fixture.Valid {
		t.Run("valid/"+tc.Name,
			func(t *testing.T) {
				var s Scalar
				switch tc.Kind {
				case "bool":
					s = Bool(tc.Bool)

				case "int":
					s = Int(tc.Int)

				case "string":
					s = String(tc.String)

				case "decimal":
					s = Decimal(tc.Coeff, tc.Scale)

				case "amount":
					s = Amount(tc.Coeff, tc.Scale, tc.Unit)

				case "time":
					s = Time(time.Unix(tc.UnixSeconds, tc.Nanosecond).UTC())

				case "duration":
					s = Duration(time.Duration(tc.DurationNS))

				default:
					t.Fatalf("unknown kind %q", tc.Kind)
				}

				require.True(t, s.Valid())

				wantBytes, err := hex.DecodeString(tc.Hex)
				require.NoError(t, err)

				gotBytes, err := encodeScalar(nil, s)
				require.NoError(t, err)
				require.Equal(t, wantBytes, gotBytes, "hex mismatch: got %x want %s", gotBytes,
					tc.Hex,
				)

				decoded, err := decodeScalar(wantBytes)
				require.NoError(t, err)
				require.True(t, s.Equal(decoded))

				jsonRaw, err := json.Marshal(s)
				require.NoError(t, err)
				var fromJSON Scalar
				require.NoError(t, json.Unmarshal(jsonRaw, &fromJSON))
				require.True(t, s.Equal(fromJSON))
			},
		)
	}

	for _, tc := range fixture.Invalid {
		t.Run("invalid/"+tc.Name,
			func(t *testing.T) {
				rawBytes, err := hex.DecodeString(tc.Hex)
				require.NoError(t, err)

				_, err = decodeScalar(rawBytes)
				require.Error(t, err, "expected invalid vector %q to fail decode", tc.Name)
			},
		)
	}
}

// TestLiveServerConformance exercises Emit, Read, After, deduplication,
// all 7 Scalar types, concurrent EmitStream batching, and auth rejection
// against a live Puls Computer instance running conformance/program-spec.json.
//
// Set PULS_CONFORMANCE_ADDR (host:port) and PULS_CONFORMANCE_TOKEN to run.
func TestLiveServerConformance(t *testing.T) {
	addr := strings.TrimSpace(os.Getenv("PULS_CONFORMANCE_ADDR"))
	token := strings.TrimSpace(os.Getenv("PULS_CONFORMANCE_TOKEN"))
	if addr == "" || token == "" {
		t.Skip("set PULS_CONFORMANCE_ADDR and PULS_CONFORMANCE_TOKEN to run live conformance")
	}

	host, port, err := net.SplitHostPort(addr)
	require.NoError(t, err, "PULS_CONFORMANCE_ADDR must be host:port")

	insecure := loopbackHost(host)
	if raw := strings.TrimSpace(os.Getenv("PULS_CONFORMANCE_INSECURE")); raw != "" {
		parsed, parseErr := strconv.ParseBool(raw)
		require.NoError(t, parseErr)
		insecure = parsed
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	conn, err := Connect(ctx,
		Config{
			Endpoint:   host,
			Port:       port,
			Credential: token,
			Insecure:   insecure,
		},
	)
	require.NoError(t, err)
	t.Cleanup(
		func() {
			require.NoError(t, conn.Close())
		},
	)

	runID := fmt.Sprintf("conf_%x", time.Now().UnixNano())

	// 1. Emit + Read-your-writes with After(pos).
	p1 := conn.Subject(runID + "_p1")
	pos1, err := p1.Emit(ctx, "match_won", Input{"points": Int(150)}, ID(runID+"_ev1"))
	require.NoError(t, err)
	require.Equal(t, p1.ID(), pos1.Subject)
	require.Positive(t, pos1.Sequence)

	// Re-emitting the same retry ID with identical input must deduplicate cleanly.
	pos1Dup, err := p1.Emit(ctx, "match_won", Input{"points": Int(150)}, ID(runID+"_ev1"))
	require.NoError(t, err)
	require.Equal(t, pos1, pos1Dup)

	profile, err := p1.Read(ctx, "profile", After(pos1))
	require.NoError(t, err)
	require.GreaterOrEqual(t, profile.Applied().Sequence, pos1.Sequence)
	xp, ok := profile.Int("xp")
	require.True(t, ok)
	require.Equal(t, int64(150), xp)
	rank, ok := profile.Int("rank")
	require.True(t, ok)
	require.Equal(t, int64(1), rank)

	// 2. Round-trip all 7 Scalar types through live Puls Computer.
	p2 := conn.Subject(runID + "_p2")
	ts := time.Date(2026, 6, 15, 12, 30, 45, 123456789, time.UTC)
	pos2, err := p2.Emit(ctx, "echo_all",
		Input{
			"b":   Bool(true),
			"i":   Int(-42),
			"s":   String("vip 世界"),
			"d":   Decimal(-125, 2),
			"a":   Amount(1250, 2, "GOLD"),
			"t":   Time(ts),
			"dur": Duration(5 * time.Second),
		},
	)
	require.NoError(t, err)

	scalars, err := p2.Read(ctx, "scalars", After(pos2))
	require.NoError(t, err)
	gotB, ok := scalars.Bool("b")
	require.True(t, ok)
	require.True(t, gotB)
	gotI, ok := scalars.Int("i")
	require.True(t, ok)
	require.Equal(t, int64(-42), gotI)
	gotS, ok := scalars.String("s")
	require.True(t, ok)
	require.Equal(t, "vip 世界", gotS)
	gotD, ok := scalars.Decimal("d")
	require.True(t, ok)
	require.Equal(t,
		DecimalValue{
			Coeff: -125,
			Scale: 2,
		},
		gotD,
	)
	gotA, ok := scalars.Amount("a")
	require.True(t, ok)
	require.Equal(t,
		AmountValue{
			Coeff: 1250,
			Scale: 2,
			Unit:  "GOLD",
		},
		gotA,
	)
	gotT, ok := scalars.Time("t")
	require.True(t, ok)
	require.Equal(t, ts, gotT)
	gotDur, ok := scalars.Duration("dur")
	require.True(t, ok)
	require.Equal(t, 5*time.Second, gotDur)

	// 3. Concurrent batching over live EmitStream.
	pBatch := conn.Subject(runID + "_batch")
	const workers = 16
	errs := make([]error, workers)
	positions := make([]Position, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			positions[idx], errs[idx] = pBatch.Emit(ctx, "match_won", Input{"points": Int(10)})
		}(i)
	}

	wg.Wait()

	var maxPos Position
	for i := range workers {
		require.NoError(t, errs[i])
		if positions[i].Sequence > maxPos.Sequence {
			maxPos = positions[i]
		}
	}

	batchProfile, err := pBatch.Read(ctx, "profile", After(maxPos))
	require.NoError(t, err)
	totalXP, ok := batchProfile.Int("xp")
	require.True(t, ok)
	require.Equal(t, int64(workers*10), totalXP)

	// 4. Invalid credential must be Refused with ReasonUnauthenticated.
	badConn, err := Connect(ctx,
		Config{
			Endpoint:   host,
			Port:       port,
			Credential: "invalid-conformance-token",
			Insecure:   insecure,
		},
	)
	require.NoError(t, err)
	defer badConn.Close()

	_, err = badConn.Subject(runID+"_unauth").Emit(ctx, "match_won", Input{"points": Int(1)})
	require.True(t, Refused(err), "unauthenticated emit must be Refused: %v", err)
	var sdkErr *Error
	require.ErrorAs(t, err, &sdkErr)
	require.Equal(t, ReasonUnauthenticated, sdkErr.Reason)
}
