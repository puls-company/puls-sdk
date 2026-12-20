package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPackedBatchRoundTrip(t *testing.T) {
	buf := AppendPackedEventsHeader(nil, 2)
	buf = AppendPackedEvent(buf,
		PackedEvent{
			Subject:     "player_1",
			ID:          "ev_1",
			Code:        "award",
			Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			PackedInput: []byte{1, 2, 3, 4},
		},
	)
	buf = AppendPackedEvent(buf,
		PackedEvent{
			Subject: "player_2",
			ID:      "ev_2",
			Code:    "reset",
		},
	)

	events, err := DecodePackedEventsInto(buf, nil)
	require.NoError(t, err)
	require.Len(t, events, 2)
	require.Equal(t, "player_1", events[0].Subject)
	require.Equal(t, "ev_1", events[0].ID)
	require.Equal(t, "award", events[0].Code)
	require.Equal(t, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		events[0].Traceparent,
	)
	require.Equal(t, []byte{1, 2, 3, 4}, events[0].PackedInput)
	require.Equal(t, "player_2", events[1].Subject)
	require.Empty(t, events[1].PackedInput)

	resBuf := AppendPackedResultsHeader(nil, 2)
	resBuf = AppendPackedResultOK(resBuf, 99)
	resBuf = AppendPackedResultErr(resBuf, 3, "invalid input")

	results, err := DecodePackedResultsInto(resBuf, nil)
	require.NoError(t, err)
	require.Equal(t,
		[]PackedResult{
			{Sequence: 99},
			{
				Code:    3,
				Message: "invalid input",
			},
		},
		results,
	)

	// Truncated frames and invalid headers must fail cleanly.
	_, err = DecodePackedEventsInto(buf[:len(buf)-2], nil)
	require.ErrorIs(t, err, ErrPackedBatch)
	_, err = DecodePackedEventsInto([]byte{99, 0}, nil)
	require.ErrorIs(t, err, ErrPackedBatch)
	_, err = DecodePackedEventsInto(append(buf, 0x00), nil)
	require.ErrorIs(t, err, ErrPackedBatch)

	_, err = DecodePackedResultsInto(resBuf[:len(resBuf)-2], nil)
	require.ErrorIs(t, err, ErrPackedBatch)
	_, err = DecodePackedResultsInto([]byte{99, 0}, nil)
	require.ErrorIs(t, err, ErrPackedBatch)
	_, err = DecodePackedResultsInto(append(resBuf, 0x00), nil)
	require.ErrorIs(t, err, ErrPackedBatch)
}

func FuzzDecodePackedEvents(f *testing.F) {
	seed := AppendPackedEventsHeader(nil, 1)
	seed = AppendPackedEvent(seed,
		PackedEvent{
			Subject: "s1",
			ID:      "id1",
			Code:    "ev",
		},
	)
	f.Add(seed)
	f.Add([]byte{1, 0})
	f.Add([]byte{1, 255, 255})
	f.Fuzz(
		func(t *testing.T, data []byte) {
			events, err := DecodePackedEventsInto(data, nil)
			if err != nil {
				return
			}

			if len(events) > MaxPackedBatchEvents {
				t.Fatalf("decoded %d events > max %d", len(events), MaxPackedBatchEvents)
			}
		},
	)
}

func FuzzDecodePackedResults(f *testing.F) {
	seed := AppendPackedResultsHeader(nil, 2)
	seed = AppendPackedResultOK(seed, 42)
	seed = AppendPackedResultErr(seed, 3, "bad")
	f.Add(seed)
	f.Add([]byte{1, 0})
	f.Fuzz(
		func(t *testing.T, data []byte) {
			res, err := DecodePackedResultsInto(data, nil)
			if err != nil {
				return
			}

			if len(res) > MaxPackedBatchEvents {
				t.Fatalf("decoded %d results > max %d", len(res), MaxPackedBatchEvents)
			}
		},
	)
}
