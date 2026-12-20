package puls

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type embeddedMeta struct {
	Tag string `puls:"tag"`
}

type samplePayload struct {
	embeddedMeta
	XP       int64         `puls:"xp"`
	VIP      bool          `puls:"vip"`
	Mode     string        `puls:"mode"`
	Rate     DecimalValue  `puls:"rate"`
	Balance  AmountValue   `puls:"balance"`
	JoinedAt time.Time     `puls:"joined_at"`
	Cooldown time.Duration `puls:"cooldown"`
	Raw      Scalar        `puls:"raw"`
	Note     *string       `puls:"note"`
	OptXP    *int64        `puls:"opt_xp"`
	Skip     string        `puls:"-"`
	private  string
}

func TestEncodeInputAndViewDecodeRoundTrip(t *testing.T) {
	joined := time.Date(2026, 12, 20, 11, 30, 0, 123456789, time.UTC)
	note := "season 1"
	src := samplePayload{
		embeddedMeta: embeddedMeta{Tag: "gold"},
		XP:           42,
		VIP:          true,
		Mode:         "duo",
		Rate: DecimalValue{
			Coeff: -125,
			Scale: 2,
		},
		Balance: AmountValue{
			Coeff: 5000,
			Scale: 2,
			Unit:  "GOLD",
		},
		JoinedAt: joined,
		Cooldown: 15 * time.Minute,
		Raw:      Int(7),
		Note:     &note,
		OptXP:    nil,
		Skip:     "ignored",
		private:  "hidden",
	}

	in, err := EncodeInput(src)
	require.NoError(t, err)
	require.Len(t, in, 10)
	_, hasOpt := in["opt_xp"]
	require.False(t, hasOpt)

	// Pointer to struct input is accepted too.
	inPtr, err := EncodeInput(&src)
	require.NoError(t, err)
	require.Equal(t, in, inPtr)

	// Scale is preserved verbatim (no normalization).
	amt, ok := in["balance"].Amount()
	require.True(t, ok)
	require.Equal(t,
		AmountValue{
			Coeff: 5000,
			Scale: 2,
			Unit:  "GOLD",
		},
		amt,
	)

	view := View{
		values: in,
		applied: Position{
			Subject:  "player_1",
			Sequence: 3,
		},
	}

	// Extra View fields are ignored, missing fields leave pre-set values untouched.
	view.values["extra_field"] = String("future")
	dst := samplePayload{Skip: "keep"}
	require.NoError(t, view.Decode(&dst))

	require.Equal(t, "gold", dst.Tag)
	require.Equal(t, int64(42), dst.XP)
	require.True(t, dst.VIP)
	require.Equal(t, "duo", dst.Mode)
	require.Equal(t,
		DecimalValue{
			Coeff: -125,
			Scale: 2,
		},
		dst.Rate,
	)
	require.Equal(t,
		AmountValue{
			Coeff: 5000,
			Scale: 2,
			Unit:  "GOLD",
		},
		dst.Balance,
	)
	require.True(t, dst.JoinedAt.Equal(joined))
	require.Equal(t, 15*time.Minute, dst.Cooldown)
	require.True(t, dst.Raw.Equal(Int(7)))
	require.NotNil(t, dst.Note)
	require.Equal(t, "season 1", *dst.Note)
	require.Nil(t, dst.OptXP)
	require.Equal(t, "keep", dst.Skip)
}

func TestEncodeDecodeRejectsInvalidInputs(t *testing.T) {
	// Invalid destinations and sources.
	var v View
	require.Error(t, v.Decode(nil))
	var notPtr struct {
		XP int64 `puls:"xp"`
	}
	require.Error(t, v.Decode(notPtr))
	var nilPtr *struct {
		XP int64 `puls:"xp"`
	}
	require.Error(t, v.Decode(nilPtr))
	x := 1
	require.Error(t, v.Decode(&x))

	_, err := EncodeInput(nil)
	require.Error(t, err)
	_, err = EncodeInput(nilPtr)
	require.Error(t, err)
	_, err = EncodeInput(42)
	require.Error(t, err)

	// Unsupported Go types (no float/int coercion).
	var floatStruct struct {
		Rate float64 `puls:"rate"`
	}
	_, err = EncodeInput(floatStruct)
	require.Error(t, err)
	require.Equal(t, ReasonInvalidInput, asSDKError(t, err).Reason)

	var plainIntStruct struct {
		XP int `puls:"xp"`
	}
	_, err = EncodeInput(plainIntStruct)
	require.Error(t, err)
	require.Equal(t, ReasonInvalidInput, asSDKError(t, err).Reason)

	// Untagged exported field is not a valid lowercase Puls code.
	var untagged struct {
		XP int64
	}
	_, err = EncodeInput(untagged)
	require.Error(t, err)

	// Duplicate tags fail cleanly.
	var dup struct {
		A int64 `puls:"same"`
		B int64 `puls:"same"`
	}
	_, err = EncodeInput(dup)
	require.Error(t, err)

	// Invalid scalar payload (scale > 9) fails on EncodeInput.
	var badScale struct {
		Balance AmountValue `puls:"balance"`
	}
	badScale.Balance = AmountValue{
		Coeff: 10,
		Scale: 10,
		Unit:  "GOLD",
	}
	_, err = EncodeInput(badScale)
	require.Error(t, err)

	// Kind mismatch fails with ReasonInvalidInput naming the field.
	mismatchView := View{values: Input{"xp": String("not_an_int")}}
	var dst struct {
		XP int64 `puls:"xp"`
	}
	err = mismatchView.Decode(&dst)
	require.Error(t, err)
	require.Equal(t, ReasonInvalidInput, asSDKError(t, err).Reason)
	require.Contains(t, err.Error(), "xp")
}
