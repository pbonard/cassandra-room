package db

import (
	"encoding/binary"
	"math/big"
	"strconv"
	"strings"

	"github.com/pbonard/cassandra-room/internal/types"
)

// decimal is a Java BigDecimal: unscaled × 10^-scale.
type decimal struct {
	unscaled *big.Int
	scale    int32
}

func decimalOf(unscaled *big.Int, scale int32) decimal { return decimal{unscaled, scale} }

func decimalFromBytes(v []byte) decimal {
	return decimal{types.VarintValue(v[4:]), int32(binary.BigEndian.Uint32(v))}
}

func (d decimal) bytes() []byte {
	return append(binary.BigEndian.AppendUint32(nil, uint32(d.scale)), types.VarintBytes(d.unscaled)...)
}

// precision is BigDecimal.precision: the number of digits of the unscaled
// value (1 for zero).
func (d decimal) precision() int {
	if d.unscaled.Sign() == 0 {
		return 1
	}
	return len(new(big.Int).Abs(d.unscaled).String())
}

func pow10(n int64) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(n), nil) }

// truncate is BigDecimal.toBigInteger: the integer part.
func (d decimal) truncate() *big.Int {
	if d.scale <= 0 {
		return new(big.Int).Mul(d.unscaled, pow10(int64(-d.scale)))
	}
	return new(big.Int).Quo(d.unscaled, pow10(int64(d.scale)))
}

// setScaleHalfUp is BigDecimal.setScale(scale, RoundingMode.HALF_UP).
func (d decimal) setScaleHalfUp(scale int32) decimal {
	if scale >= d.scale {
		return decimal{new(big.Int).Mul(d.unscaled, pow10(int64(scale-d.scale))), scale}
	}
	div := pow10(int64(d.scale - scale))
	q, r := new(big.Int).QuoRem(d.unscaled, div, new(big.Int))
	// Away from zero when the discarded part is at least half.
	if new(big.Int).Mul(new(big.Int).Abs(r), big.NewInt(2)).Cmp(div) >= 0 {
		if d.unscaled.Sign() < 0 {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	return decimal{q, scale}
}

func (d decimal) float(prec uint) *big.Float {
	f := new(big.Float).SetPrec(prec).SetInt(d.unscaled)
	if d.scale > 0 {
		f.Quo(f, new(big.Float).SetPrec(prec).SetInt(pow10(int64(d.scale))))
	} else if d.scale < 0 {
		f.Mul(f, new(big.Float).SetPrec(prec).SetInt(pow10(int64(-d.scale))))
	}
	return f
}

// decimalMath is DecimalType's exp, log and log10: computed to the
// argument's precision, at least 32 and at most 10000 significant digits,
// rounded half-even (as BigDecimalMath with that MathContext).
func decimalMath(name string, d decimal) (decimal, error) {
	digits := min(max(d.precision(), 32), 10000)
	if name != "exp" && d.unscaled.Sign() <= 0 {
		if name == "log" {
			return decimal{}, arithmeticFailure("Natural log of number zero or less")
		}
		return decimal{}, arithmeticFailure("Log10 of number zero or less")
	}
	// Exact results BigDecimalMath returns as such.
	one := decimal{big.NewInt(1), 0}
	switch {
	case name == "exp" && d.unscaled.Sign() == 0:
		return one, nil
	case name != "exp" && d.float(64).Cmp(big.NewFloat(1)) == 0:
		return decimal{big.NewInt(0), 0}, nil
	}
	prec := uint(float64(digits)*3.33) + 64
	x := d.float(prec)
	var r *big.Float
	switch name {
	case "exp":
		// e^x overflows any representation long before x reaches 2^31.
		if x.MantExp(nil) > 31 {
			return decimal{}, arithmeticFailure("Overflow")
		}
		r = bigExp(x, prec)
	case "log":
		r = bigLog(x, prec)
	case "log10":
		r = new(big.Float).SetPrec(prec).Quo(bigLog(x, prec), bigLog(new(big.Float).SetPrec(prec).SetInt64(10), prec))
	}
	return roundSignificant(r, digits), nil
}

// roundSignificant rounds a value to a number of significant digits, half
// even, as a decimal.
func roundSignificant(f *big.Float, digits int) decimal {
	s := f.Text('e', digits-1) // d.ddde±x, rounded to nearest even
	mant, exp, _ := strings.Cut(s, "e")
	e, _ := strconv.Atoi(exp)
	neg := strings.HasPrefix(mant, "-")
	mant = strings.TrimPrefix(mant, "-")
	intPart, frac, _ := strings.Cut(mant, ".")
	u, _ := new(big.Int).SetString(intPart+frac, 10)
	if neg {
		u.Neg(u)
	}
	return decimal{u, int32(len(frac) - e)}
}

// bigExp computes e^x: x is halved until small, the Taylor series summed,
// and the result squared back.
func bigExp(x *big.Float, prec uint) *big.Float {
	k := 0
	if e := x.MantExp(nil); e > -2 {
		k = e + 2
	}
	work := prec + uint(k) + 32
	y := new(big.Float).SetPrec(work).SetMantExp(x, -k)
	sum := new(big.Float).SetPrec(work).SetInt64(1)
	term := new(big.Float).SetPrec(work).SetInt64(1)
	eps := new(big.Float).SetPrec(work).SetMantExp(big.NewFloat(1), -int(work))
	for n := int64(1); ; n++ {
		term.Mul(term, y)
		term.Quo(term, new(big.Float).SetPrec(work).SetInt64(n))
		sum.Add(sum, term)
		if new(big.Float).Abs(term).Cmp(eps) < 0 {
			break
		}
	}
	for i := 0; i < k; i++ {
		sum.Mul(sum, sum)
	}
	return sum.SetPrec(prec)
}

// bigLog computes ln(x) for x > 0: x = m·2^e with m in [0.5, 1), and
// ln(m) = 2·atanh((m-1)/(m+1)).
func bigLog(x *big.Float, prec uint) *big.Float {
	work := prec + 32
	m := new(big.Float).SetPrec(work)
	e := x.MantExp(m)
	r := atanhLog(m, work)
	if e != 0 {
		ln2 := atanhLog(new(big.Float).SetPrec(work).SetFloat64(0.5), work)
		ln2.Neg(ln2)
		r.Add(r, ln2.Mul(ln2, new(big.Float).SetPrec(work).SetInt64(int64(e))))
	}
	return r.SetPrec(prec)
}

func atanhLog(m *big.Float, work uint) *big.Float {
	one := new(big.Float).SetPrec(work).SetInt64(1)
	z := new(big.Float).SetPrec(work).Sub(m, one)
	z.Quo(z, new(big.Float).SetPrec(work).Add(m, one))
	z2 := new(big.Float).SetPrec(work).Mul(z, z)
	sum := new(big.Float).SetPrec(work).Set(z)
	term := new(big.Float).SetPrec(work).Set(z)
	eps := new(big.Float).SetPrec(work).SetMantExp(big.NewFloat(1), -int(work))
	for n := int64(3); ; n += 2 {
		term.Mul(term, z2)
		t := new(big.Float).SetPrec(work).Quo(term, new(big.Float).SetPrec(work).SetInt64(n))
		sum.Add(sum, t)
		if t.Sign() == 0 || new(big.Float).Abs(t).Cmp(eps) < 0 {
			break
		}
	}
	return sum.Mul(sum, new(big.Float).SetPrec(work).SetInt64(2))
}
