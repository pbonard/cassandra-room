package db

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
)

func dec(t *testing.T, s string) decimal {
	t.Helper()
	var u, e string = s, ""
	for i := range s {
		if s[i] == 'e' || s[i] == 'E' {
			u, e = s[:i], s[i+1:]
		}
	}
	scale := int64(0)
	if e != "" {
		n, ok := new(big.Int).SetString(e, 10)
		require.True(t, ok)
		scale = -n.Int64()
	}
	for i := range u {
		if u[i] == '.' {
			scale += int64(len(u) - i - 1)
			u = u[:i] + u[i+1:]
			break
		}
	}
	v, ok := new(big.Int).SetString(u, 10)
	require.True(t, ok)
	return decimal{v, int32(scale)}
}

func decText(d decimal) string {
	return d.unscaled.String() + "e" + big.NewInt(-int64(d.scale)).String()
}

func TestDecimalMathExtremes(t *testing.T) {
	// The log of a value next to 1 is not 0.
	r, err := decimalMath("log", dec(t, "1.0000000000000000000000000000000000000001"))
	require.NoError(t, err)
	require.Equal(t, "99999999999999999999999999999999999999995e-81", decText(r))
	r, err = decimalMath("log10", dec(t, "1e-1000000000"))
	require.NoError(t, err)
	require.Equal(t, "-10000000000000000000000000000000e-22", decText(r))
	r, err = decimalMath("log10", dec(t, "1.000"))
	require.NoError(t, err)
	require.Equal(t, "0e0", decText(r))
	// Extreme scales neither overflow nor spell out their digits.
	r, err = decimalMath("exp", dec(t, "1e-1000000000"))
	require.NoError(t, err)
	require.Equal(t, "10000000000000000000000000000000e-31", decText(r))
	require.Equal(t, "0e0", decText(dec(t, "1e-1000000000").setScaleHalfUp(0)))
	require.Equal(t, "1e1000000000", decText(dec(t, "1e1000000000").setScaleHalfUp(0)))
	require.Equal(t, "1e0", decText(dec(t, "0.5").setScaleHalfUp(0)))
	require.Equal(t, "0", dec(t, "1e-1000000000").truncate().String())
	// e^x with a large x is 10^n times a mantissa.
	r, err = decimalMath("exp", dec(t, "1e8"))
	require.NoError(t, err)
	require.Equal(t, int32(31-43429448), r.scale)
	r, err = decimalMath("exp", dec(t, "-1e8"))
	require.NoError(t, err)
	require.Equal(t, int32(31+43429449), r.scale)
	for _, x := range []string{"1e10", "3e9", "1e1000000000"} {
		_, err = decimalMath("exp", dec(t, x))
		require.ErrorContains(t, err, "Overflow", x)
	}
	_, err = decimalMath("exp", dec(t, "-1e1000000000"))
	require.ErrorContains(t, err, "Overflow")
	r, err = decimalMath("exp", dec(t, "1"))
	require.NoError(t, err)
	require.Equal(t, "27182818284590452353602874713527e-31", decText(r))
}
