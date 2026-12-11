package db

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha3"
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/pbonard/cassandra-room/internal/cql"
	"github.com/pbonard/cassandra-room/internal/types"
)

// Native scalar functions of Cassandra 5.0 usable in selections and in
// terms: the math functions (MathFcts), the collection functions
// (CollectionFcts), the human helper functions (FormatFcts) and the
// masking functions (masking.MaskingFcts). Each is resolved, as
// Cassandra's FunctionResolver does, from its name and the types of its
// arguments (an untyped literal has its preferred type, and a bind marker
// takes the type the function gives it).

// fnArg is an argument of a function call being prepared.
type fnArg struct {
	// typ is the argument's type: a column's or a nested call's, an
	// untyped literal's preferred type, or nil for a bind marker.
	typ *types.Type
	// lit marks an untyped literal: it may also be given another type.
	lit bool
}

// scalarFn is a resolved native scalar function.
type scalarFn struct {
	name string      // system.<name>, as Cassandra names its result column
	ret  *types.Type // the result's type
	// args are the types its arguments are prepared as and passed in.
	args []*types.Type
	// nullSafe functions are called with null arguments; the others
	// return null when any argument is null.
	nullSafe bool
	call     func(args [][]byte) ([]byte, error)
	// mask marks a masking function (the only ones a column mask may use).
	mask bool
}

func (f *scalarFn) apply(args [][]byte) ([]byte, error) {
	if !f.nullSafe {
		for _, a := range args {
			if a == nil {
				return nil, nil
			}
		}
	}
	return f.call(args)
}

// signature renders a function's signature as Cassandra lists them.
func signature(name string, args []*types.Type, ret *types.Type) string {
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = a.String()
	}
	return fmt.Sprintf("%s : (%s) -> %s", name, strings.Join(parts, ", "), ret)
}

// scalarFunctions are the names resolveScalar knows.
var scalarFunctions = map[string]bool{
	"abs": true, "exp": true, "log": true, "log10": true, "round": true,
	"map_keys": true, "map_values": true, "collection_count": true, "collection_min": true,
	"collection_max": true, "collection_sum": true, "collection_avg": true,
	"format_bytes": true, "format_time": true,
	"mask_null": true, "mask_default": true, "mask_replace": true, "mask_inner": true,
	"mask_outer": true, "mask_hash": true,
}

// mathTypes are the types of the math functions' overloads, in
// Cassandra's order.
var mathTypes = []*types.Type{types.TinyintType, types.SmallintType, types.IntType, types.FloatType,
	types.BigintType, types.DoubleType, types.VarintType, types.DecimalType, types.CounterType}

// resolveScalar resolves a call of a native scalar function. receiver, if
// known, is the type its result is assigned to (it types bind markers).
// It returns nil, nil if name is not one of these functions.
func resolveScalar(name string, args []fnArg, receiver *types.Type) (*scalarFn, error) {
	name = strings.ToLower(strings.TrimPrefix(strings.ToLower(name), "system."))
	if !scalarFunctions[name] {
		return nil, nil
	}
	full := "system." + name
	nargs := func(min, max int) error {
		if len(args) < min || len(args) > max {
			if min == max {
				return invalidf("Invalid number of arguments in call to function %s: %d required but %d provided", full, min, len(args))
			}
			return invalidf("Invalid number of arguments for function %s, expected between %d and %d but found %d", full, min, max, len(args))
		}
		return nil
	}
	noMatch := func() error {
		return invalidf("Invalid call to function %s, none of its type signatures match", name)
	}
	switch name {
	case "abs", "exp", "log", "log10", "round":
		if err := nargs(1, 1); err != nil {
			return nil, err
		}
		t := args[0].typ
		if t != nil && args[0].lit && receiver != nil && numericRank[receiver.Kind] != 0 {
			// A constant takes the receiver's type where it can.
			switch t.Kind {
			case types.Int, types.Bigint, types.Varint:
				t = receiver
			case types.Double, types.Decimal:
				if k := receiver.Kind; k == types.Float || k == types.Double || k == types.Decimal {
					t = receiver
				}
			}
		}
		if t == nil {
			if receiver == nil || numericRank[receiver.Kind] == 0 {
				sigs := make([]string, len(mathTypes))
				for i, mt := range mathTypes {
					sigs[i] = signature(full, []*types.Type{mt}, mt)
				}
				return nil, invalidf("Ambiguous call to function %s (can be matched by following signatures: %s): use type casts to disambiguate", full, strings.Join(sigs, ", "))
			}
			t = receiver
		}
		if numericRank[t.Kind] == 0 {
			return nil, noMatch()
		}
		return &scalarFn{name: full, ret: t, args: []*types.Type{t}, call: func(a [][]byte) ([]byte, error) {
			return mathFunction(name, t, a[0])
		}}, nil
	case "map_keys", "map_values", "collection_count", "collection_min", "collection_max", "collection_sum", "collection_avg":
		if err := nargs(1, 1); err != nil {
			return nil, err
		}
		t := args[0].typ
		if t == nil {
			return nil, invalidf("Cannot infer type of argument ? in call to function %s: use type casts to disambiguate", full)
		}
		return collectionFunction(name, full, t, noMatch)
	case "format_bytes", "format_time":
		if err := nargs(1, 3); err != nil {
			return nil, err
		}
		t := args[0].typ
		if t == nil {
			return nil, invalidf("Cannot infer type of argument ? in call to function %s: use type casts to disambiguate", full)
		}
		switch t.Kind {
		case types.Int, types.Tinyint, types.Smallint, types.Bigint, types.Varint, types.Ascii, types.Text:
		default:
			return nil, noMatch()
		}
		at := []*types.Type{t}
		for _, a := range args[1:] {
			if a.typ != nil && !a.lit && a.typ.Kind != types.Ascii {
				return nil, noMatch()
			}
			at = append(at, types.AsciiType)
		}
		bytes := name == "format_bytes"
		return &scalarFn{name: full, ret: types.TextType, args: at, nullSafe: true, call: func(a [][]byte) ([]byte, error) {
			return formatFunction(bytes, at[0], a)
		}}, nil
	case "mask_null", "mask_default":
		if err := nargs(1, 1); err != nil {
			return nil, err
		}
		t := args[0].typ
		if t == nil {
			return nil, invalidf("Cannot infer type of argument ? in call to function %s: use type casts to disambiguate", full)
		}
		if name == "mask_null" {
			return &scalarFn{name: full, ret: t, args: []*types.Type{t}, nullSafe: true, mask: true,
				call: func([][]byte) ([]byte, error) { return nil, nil }}, nil
		}
		v, err := maskedValue(t)
		if err != nil {
			return nil, err
		}
		return &scalarFn{name: full, ret: t, args: []*types.Type{t}, nullSafe: true, mask: true,
			call: func([][]byte) ([]byte, error) { return v, nil }}, nil
	case "mask_replace":
		if err := nargs(2, 2); err != nil {
			return nil, err
		}
		t := args[0].typ
		if t == nil {
			t = args[1].typ
		}
		if t == nil {
			return nil, invalidf("Cannot infer type of argument ? in call to function %s: use type casts to disambiguate", full)
		}
		if args[0].typ != nil && !args[0].lit && args[1].typ != nil && !args[1].lit && !args[1].typ.Equal(t) {
			return nil, noMatch()
		}
		return &scalarFn{name: full, ret: t, args: []*types.Type{t, t}, nullSafe: true, mask: true,
			call: func(a [][]byte) ([]byte, error) { return a[1], nil }}, nil
	case "mask_inner", "mask_outer":
		if err := nargs(3, 4); err != nil {
			return nil, err
		}
		t := args[0].typ
		if t == nil {
			return nil, invalidf("Cannot infer type of argument ? in call to function %s: use type casts to disambiguate", full)
		}
		if t.Kind != types.Text && t.Kind != types.Ascii {
			return nil, noMatch()
		}
		for i, a := range args[1:] {
			want := types.Int
			if i == 2 {
				want = types.Text
			}
			if a.typ != nil && !a.lit && a.typ.Kind != want {
				return nil, noMatch()
			}
		}
		at := []*types.Type{t, types.IntType, types.IntType}
		if len(args) == 4 {
			at = append(at, types.TextType)
		}
		inner := name == "mask_inner"
		return &scalarFn{name: full, ret: t, args: at, nullSafe: true, mask: true, call: func(a [][]byte) ([]byte, error) {
			return partialMask(full, inner, t, a)
		}}, nil
	case "mask_hash":
		if err := nargs(1, 2); err != nil {
			return nil, err
		}
		t := args[0].typ
		if t == nil {
			return nil, invalidf("Cannot infer type of argument ? in call to function %s: use type casts to disambiguate", full)
		}
		if len(args) == 2 && args[1].typ != nil && !args[1].lit && args[1].typ.Kind != types.Text {
			return nil, noMatch()
		}
		at := []*types.Type{t}
		if len(args) == 2 {
			at = append(at, types.TextType)
		}
		return &scalarFn{name: full, ret: types.BlobType, args: at, nullSafe: true, mask: true, call: func(a [][]byte) ([]byte, error) {
			if a[0] == nil {
				return nil, nil
			}
			algorithm := "SHA-256"
			if len(a) == 2 && a[1] != nil {
				algorithm = string(a[1])
			}
			h, err := messageDigest(algorithm)
			if err != nil {
				return nil, err
			}
			h.Write(a[0])
			return h.Sum(nil), nil
		}}, nil
	}
	return nil, nil
}

// ---- math functions (MathFcts, NumberType's abs, exp, log, log10, round) ----

// arithmeticFailure is the error Cassandra reports for an ArithmeticException
// a native function throws (a server error).
func arithmeticFailure(msg string) error {
	return errors.New("java.lang.ArithmeticException: " + msg)
}

// javaD2L converts a double to a long as Java's (long) cast does.
func javaD2L(f float64) int64 {
	switch {
	case math.IsNaN(f):
		return 0
	case f >= math.MaxInt64:
		return math.MaxInt64
	case f <= math.MinInt64:
		return math.MinInt64
	}
	return int64(f)
}

// javaD2I converts a double to an int as Java's (int) cast does; a cast to
// byte or short goes through int.
func javaD2I(f float64) int32 {
	switch {
	case math.IsNaN(f):
		return 0
	case f >= math.MaxInt32:
		return math.MaxInt32
	case f <= math.MinInt32:
		return math.MinInt32
	}
	return int32(f)
}

// javaRound is Java's Math.round(double): the closest long, ties rounding
// up.
func javaRound(f float64) int64 {
	if math.IsNaN(f) {
		return 0
	}
	r := math.Floor(f)
	if f-r >= 0.5 {
		r++
	}
	return javaD2L(r)
}

// javaRoundFloat is Java's Math.round(float): the closest int.
func javaRoundFloat(f float32) int32 {
	if f != f {
		return 0
	}
	x := float64(f)
	r := math.Floor(x)
	if x-r >= 0.5 {
		r++
	}
	return javaD2I(r)
}

// maxVarintDigits bounds the varint exp returns: e^x for x up to about
// 2.3 million.
const maxVarintDigits = 1 << 20

func mathFunction(name string, t *types.Type, v []byte) ([]byte, error) {
	if len(v) == 0 {
		return nil, nil
	}
	fn := map[string]func(float64) float64{"exp": math.Exp, "log": math.Log, "log10": math.Log10}[name]
	switch t.Kind {
	case types.Tinyint, types.Smallint, types.Int, types.Bigint, types.Counter:
		var x int64
		switch t.Kind {
		case types.Tinyint:
			x = int64(int8(v[0]))
		case types.Smallint:
			x = int64(int16(binary.BigEndian.Uint16(v)))
		case types.Int:
			x = int64(int32(binary.BigEndian.Uint32(v)))
		default:
			x = int64(binary.BigEndian.Uint64(v))
		}
		var r int64
		switch name {
		case "abs":
			r = x
			if x < 0 {
				r = -x // the most negative value stays itself, as in Java
			}
		case "round":
			r = x
		default:
			f := fn(float64(x))
			if t.Kind == types.Bigint || t.Kind == types.Counter {
				r = javaD2L(f)
			} else {
				r = int64(javaD2I(f))
			}
		}
		switch t.Kind {
		case types.Tinyint:
			return []byte{byte(r)}, nil
		case types.Smallint:
			return binary.BigEndian.AppendUint16(nil, uint16(r)), nil
		case types.Int:
			return binary.BigEndian.AppendUint32(nil, uint32(r)), nil
		}
		return binary.BigEndian.AppendUint64(nil, uint64(r)), nil
	case types.Float:
		x := math.Float32frombits(binary.BigEndian.Uint32(v))
		var r float32
		switch name {
		case "abs":
			r = float32(math.Abs(float64(x)))
		case "round":
			r = float32(javaRoundFloat(x))
		default:
			r = float32(fn(float64(x)))
		}
		return binary.BigEndian.AppendUint32(nil, math.Float32bits(r)), nil
	case types.Double:
		x := math.Float64frombits(binary.BigEndian.Uint64(v))
		var r float64
		switch name {
		case "abs":
			r = math.Abs(x)
		case "round":
			r = float64(javaRound(x))
		default:
			r = fn(x)
		}
		return binary.BigEndian.AppendUint64(nil, math.Float64bits(r)), nil
	case types.Varint:
		x := types.VarintValue(v)
		switch name {
		case "abs":
			return types.VarintBytes(new(big.Int).Abs(x)), nil
		case "round":
			return v, nil
		}
		d := decimalOf(x, 0)
		r, err := decimalMath(name, d)
		if err != nil {
			return nil, err
		}
		if -int64(r.scale) > maxVarintDigits {
			// The integer would have hundreds of millions of digits.
			return nil, arithmeticFailure("Overflow")
		}
		return types.VarintBytes(r.truncate()), nil
	case types.Decimal:
		d := decimalFromBytes(v)
		switch name {
		case "abs":
			d.unscaled = new(big.Int).Abs(d.unscaled)
			return d.bytes(), nil
		case "round":
			return d.setScaleHalfUp(0).bytes(), nil
		}
		r, err := decimalMath(name, d)
		if err != nil {
			return nil, err
		}
		return r.bytes(), nil
	}
	return nil, fmt.Errorf("db: %s of %s", name, t)
}

// ---- collection functions (CollectionFcts) ----

func collectionFunction(name, full string, t *types.Type, noMatch func() error) (*scalarFn, error) {
	isMap := t.Kind == types.Map
	setOrList := t.Kind == types.Set || t.Kind == types.List
	switch {
	case (name == "map_keys" || name == "map_values") && !isMap,
		name == "collection_count" && !isMap && !setOrList,
		(name == "collection_min" || name == "collection_max" || name == "collection_sum" || name == "collection_avg") && !setOrList:
		return nil, noMatch()
	}
	if (name == "collection_sum" || name == "collection_avg") && (numericRank[t.Elems[0].Kind] == 0 || t.Elems[0].Kind == types.Counter) {
		return nil, noMatch()
	}
	per := 1
	if isMap {
		per = 2
	}
	elems := func(v []byte) ([][]byte, error) { return types.SplitCollection(v, per) }
	fn := &scalarFn{name: full, args: []*types.Type{t}}
	switch name {
	case "map_keys", "map_values":
		if name == "map_keys" {
			fn.ret = types.SetOf(t.Elems[0], false)
		} else {
			fn.ret = types.ListOf(t.Elems[1], false)
		}
		off := 0
		if name == "map_values" {
			off = 1
		}
		fn.call = func(a [][]byte) ([]byte, error) {
			es, err := elems(a[0])
			if err != nil {
				return nil, err
			}
			var out [][]byte
			for i := off; i < len(es); i += 2 {
				out = append(out, es[i])
			}
			return types.BuildCollection(len(out), out), nil
		}
	case "collection_count":
		fn.ret = types.IntType
		fn.call = func(a [][]byte) ([]byte, error) {
			if len(a[0]) < 4 {
				return nil, errors.New("invalid collection value")
			}
			return a[0][:4:4], nil
		}
	case "collection_min", "collection_max":
		et := t.Elems[0]
		fn.ret = et
		fn.call = func(a [][]byte) ([]byte, error) {
			es, err := elems(a[0])
			if err != nil {
				return nil, err
			}
			var best []byte
			for _, e := range es {
				if e == nil {
					continue
				}
				if best == nil {
					best = e
					continue
				}
				c := types.Compare(et, e, best)
				if name == "collection_min" && c < 0 || name == "collection_max" && c > 0 {
					best = e
				}
			}
			return best, nil
		}
	case "collection_sum", "collection_avg":
		et := t.Elems[0]
		fn.ret = et
		fn.call = func(a [][]byte) ([]byte, error) {
			es, err := elems(a[0])
			if err != nil {
				return nil, err
			}
			// As the sum and avg aggregates (aggState) do.
			sum := new(big.Rat)
			var n int64
			for _, e := range es {
				if len(e) == 0 {
					continue
				}
				x := numericValue(et, e)
				if x == nil {
					x = new(big.Rat)
				}
				sum.Add(sum, x)
				n++
			}
			if name == "collection_avg" && n > 0 {
				sum.Quo(sum, new(big.Rat).SetInt64(n))
			}
			return fromRat(et, sum), nil
		}
	}
	return fn, nil
}

// ---- human helper functions (FormatFcts) ----

// javaFormat2 formats a non-negative double as Java's DecimalFormat("#.##")
// with RoundingMode.HALF_UP does: at most two decimals, none if they are
// zero. Like DecimalFormat, it rounds the shortest decimal representation
// of the double, deciding a tie by its exact binary value.
func javaFormat2(f float64) string {
	s := strconv.FormatFloat(f, 'f', -1, 64)
	intPart, frac, _ := strings.Cut(s, ".")
	if len(frac) > 2 {
		up := frac[2] > '5' || frac[2] == '5' && (len(frac) > 3 || exactAboveOrAtTie(f, intPart+"."+frac[:2]+"5"))
		d := new(big.Int)
		d.SetString(intPart+frac[:2], 10)
		if up {
			d.Add(d, big.NewInt(1))
		}
		digits := fmt.Sprintf("%03s", d.String())
		intPart, frac = digits[:len(digits)-2], digits[len(digits)-2:]
	}
	frac = strings.TrimRight(frac, "0")
	if frac == "" {
		return intPart
	}
	return intPart + "." + frac
}

// exactAboveOrAtTie reports whether the exact value of f is at least the
// decimal tie (HALF_UP rounds a tie up).
func exactAboveOrAtTie(f float64, tie string) bool {
	t, _ := new(big.Rat).SetString(tie)
	x := new(big.Rat).SetFloat64(f)
	return x == nil || x.Cmp(t) >= 0
}

var formatTimeUnits = map[string]float64{"d": 86400e9, "h": 3600e9, "m": 60e9, "s": 1e9, "ms": 1e6, "us": 1e3, "µs": 1e3, "ns": 1}

func formatFunction(bytesFn bool, t *types.Type, a [][]byte) ([]byte, error) {
	// An empty number is null (its type's compose gives null).
	if a[0] == nil || len(a[0]) == 0 && t.Kind != types.Ascii && t.Kind != types.Text {
		return nil, nil
	}
	for _, x := range a {
		if x == nil {
			return nil, invalidf("none of the arguments may be null")
		}
	}
	var value int64
	switch t.Kind {
	case types.Ascii, types.Text:
		s := string(a[0])
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, invalidf("unable to convert string '%s' to a value of type long", s)
		}
		value = n
	case types.Varint:
		value = types.VarintValue(a[0]).Int64() // BigInteger.longValue: the low 64 bits
	default:
		value = numericValue(t, a[0]).Num().Int64()
	}
	if value < 0 {
		return nil, invalidf("value must be non-negative")
	}
	if bytesFn {
		return formatBytes(value, a[1:])
	}
	return formatTime(value, a[1:])
}

var storageUnits = []string{"B", "KiB", "MiB", "GiB"}

func storageUnit(s string) (int, error) {
	for i, u := range storageUnits {
		if strings.EqualFold(u, s) {
			return i, nil
		}
	}
	return 0, invalidf("Unsupported data storage unit: %s. Supported units are: %s", s, strings.Join(storageUnits, ", "))
}

func formatBytes(value int64, units [][]byte) ([]byte, error) {
	from, to := 0, 0
	switch len(units) {
	case 0:
		switch {
		case value > 1<<30:
			to = 3
		case value > 1<<20:
			to = 2
		case value > 1<<10:
			to = 1
		}
	case 1:
		var err error
		if to, err = storageUnit(string(units[0])); err != nil {
			return nil, err
		}
	default:
		var err error
		if from, err = storageUnit(string(units[0])); err != nil {
			return nil, err
		}
		if to, err = storageUnit(string(units[1])); err != nil {
			return nil, err
		}
	}
	// DataStorageUnit: to a larger unit divides as doubles; to a smaller
	// one multiplies as longs, saturating.
	var r float64
	if to <= from {
		m := int64(1) << (10 * (from - to))
		if value > math.MaxInt64/m {
			r = float64(math.MaxInt64)
		} else {
			r = float64(value * m)
		}
	} else {
		r = float64(value) / float64(int64(1)<<(10*(to-from)))
	}
	return []byte(javaFormat2(r) + " " + storageUnits[to]), nil
}

func timeUnit(s string) (float64, error) {
	if f, ok := formatTimeUnits[strings.ToLower(s)]; ok {
		return f, nil
	}
	return 0, invalidf("Unsupported time unit: %s. Supported units are: ns, us, ms, s, m, h, d", s)
}

func formatTime(value int64, units [][]byte) ([]byte, error) {
	if len(units) == 0 {
		for _, u := range []struct {
			name string
			ms   int64
		}{{"d", 86400000}, {"h", 3600000}, {"m", 60000}, {"s", 1000}} {
			if value >= u.ms {
				return []byte(javaFormat2(float64(value)/float64(u.ms)) + " " + u.name), nil
			}
		}
		return []byte(javaFormat2(float64(value)) + " ms"), nil
	}
	from := 1e6
	target := string(units[0])
	if len(units) == 2 {
		var err error
		if from, err = timeUnit(string(units[0])); err != nil {
			return nil, err
		}
		target = string(units[1])
	}
	to, err := timeUnit(target)
	if err != nil {
		return nil, err
	}
	// The unit as written, whatever its case (FormatFcts echoes
	// targetUnitAsString).
	return []byte(javaFormat2(float64(value)*(from/to)) + " " + target), nil
}

// ---- masking functions (masking.MaskingFcts) ----

// maskedValue is the value mask_default gives a type
// (AbstractType.getMaskedValue).
func maskedValue(t *types.Type) ([]byte, error) {
	switch t.Kind {
	case types.Ascii, types.Text:
		return []byte("****"), nil
	case types.Boolean, types.Tinyint:
		return []byte{0}, nil
	case types.Blob:
		return []byte{}, nil
	case types.Smallint:
		return []byte{0, 0}, nil
	case types.Int, types.Float:
		return []byte{0, 0, 0, 0}, nil
	case types.Bigint, types.Counter, types.Timestamp, types.Double, types.Time:
		return make([]byte, 8), nil
	case types.Decimal:
		return []byte{0, 0, 0, 0, 0}, nil // scale 0, unscaled 0
	case types.Varint:
		return []byte{0}, nil
	case types.Duration:
		return types.EncodeDuration(0, 0, 0), nil
	case types.Inet:
		return []byte{0, 0, 0, 0}, nil
	case types.UUID:
		return make([]byte, 16), nil
	case types.Timeuuid:
		return boundTimeUUID(0, false), nil
	case types.Date:
		return []byte{0x80, 0, 0, 0}, nil // the epoch
	case types.List, types.Set, types.Map:
		return types.BuildCollection(0, nil), nil
	case types.Tuple, types.UDT:
		fields := make([][]byte, len(t.Elems))
		for i, e := range t.Elems {
			v, err := maskedValue(e)
			if err != nil {
				return nil, err
			}
			fields[i] = v
		}
		return types.BuildTuple(fields), nil
	}
	return nil, invalidf("There isn't a defined masked value for type %s", t)
}

// partialMask is mask_inner and mask_outer (PartialMaskingFunction): it
// replaces the characters (UTF-16 units, as Java's) of the inner part, or
// of the outer parts, with the padding character.
func partialMask(name string, inner bool, t *types.Type, a [][]byte) ([]byte, error) {
	if a[0] == nil {
		return nil, nil
	}
	// A null or empty bound is 0 (an empty int composes to null).
	bound := func(v []byte) int32 {
		if len(v) != 4 {
			return 0
		}
		return int32(binary.BigEndian.Uint32(v))
	}
	begin, end := bound(a[1]), bound(a[2])
	padding := uint16('*')
	if len(a) == 4 && a[3] != nil {
		p := utf16.Encode([]rune(string(a[3])))
		if len(p) != 1 {
			return nil, invalidf("The padding argument for function %s should be single-character, but '%s' has %d characters.", name, a[3], len(p))
		}
		padding = p[0]
	}
	units := utf16.Encode([]rune(string(a[0])))
	// In int arithmetic, wrapping as Java's does (PartialMaskingFunction).
	endIndex := int32(len(units)) - 1 - end
	for i := range units {
		pos := int32(i)
		masked := pos >= begin && pos <= endIndex
		if !inner {
			masked = pos < begin || pos > endIndex
		}
		if masked {
			units[i] = padding
		}
	}
	// A surrogate left alone encodes as '?', as Java's UTF-8 encoder does.
	var b strings.Builder
	for i := 0; i < len(units); i++ {
		u := units[i]
		switch {
		case utf16.IsSurrogate(rune(u)) && i+1 < len(units) && u < 0xdc00 && units[i+1] >= 0xdc00 && units[i+1] < 0xe000:
			b.WriteRune(utf16.DecodeRune(rune(u), rune(units[i+1])))
			i++
		case utf16.IsSurrogate(rune(u)):
			b.WriteByte('?')
		default:
			b.WriteRune(rune(u))
		}
	}
	out := b.String()
	if t.Kind == types.Ascii {
		// AsciiType encodes what is not ASCII as '?'.
		o := make([]byte, 0, len(out))
		for _, c := range out {
			if c > 127 {
				c = '?'
			}
			o = append(o, byte(c))
		}
		out = string(o)
	}
	return []byte(out), nil
}

// messageDigest is Java's MessageDigest.getInstance, for the algorithms
// every JDK provides (names compare without case).
func messageDigest(algorithm string) (hash.Hash, error) {
	switch strings.ToUpper(algorithm) {
	case "MD5":
		return md5.New(), nil
	case "SHA", "SHA1", "SHA-1":
		return sha1.New(), nil
	case "SHA-224", "SHA224":
		return sha256.New224(), nil
	case "SHA-256", "SHA256":
		return sha256.New(), nil
	case "SHA-384", "SHA384":
		return sha512.New384(), nil
	case "SHA-512", "SHA512":
		return sha512.New(), nil
	case "SHA-512/224", "SHA512/224":
		return sha512.New512_224(), nil
	case "SHA-512/256", "SHA512/256":
		return sha512.New512_256(), nil
	case "SHA3-224":
		return sha3.New224(), nil
	case "SHA3-256":
		return sha3.New256(), nil
	case "SHA3-384":
		return sha3.New384(), nil
	case "SHA3-512":
		return sha3.New512(), nil
	}
	return nil, invalidf("Hash algorithm not found: %s", algorithm)
}

// literalType is the preferred type of an untyped constant
// (Constants.Type.getPreferedTypeFor), the type it has as a function
// argument when nothing else types it.
func literalType(l *cql.Literal) *types.Type {
	switch l.Kind {
	case types.LitString:
		for i := 0; i < len(l.Text); i++ {
			if l.Text[i] >= 0x80 {
				return types.TextType
			}
		}
		return types.AsciiType
	case types.LitInteger:
		n, ok := new(big.Int).SetString(l.Text, 10)
		switch {
		case !ok || !n.IsInt64():
			return types.VarintType
		case n.Int64() >= math.MinInt32 && n.Int64() <= math.MaxInt32:
			return types.IntType
		}
		return types.BigintType
	case types.LitFloat:
		switch strings.TrimPrefix(l.Text, "-") {
		case "NaN", "Infinity":
			return types.DoubleType
		}
		// A huge exponent can't be a double (and isn't worth a big.Rat).
		if _, exp, ok := strings.Cut(strings.ToLower(l.Text), "e"); ok {
			if n, err := strconv.Atoi(exp); err != nil || n > 400 || n < -400 {
				return types.DecimalType
			}
		}
		r, ok := new(big.Rat).SetString(l.Text)
		if !ok {
			return types.DecimalType
		}
		f, _ := r.Float64()
		if math.IsInf(f, 0) {
			return types.DecimalType
		}
		if s, ok := new(big.Rat).SetString(strconv.FormatFloat(f, 'g', -1, 64)); ok && s.Cmp(r) == 0 {
			return types.DoubleType
		}
		return types.DecimalType
	case types.LitBoolean:
		return types.BooleanType
	case types.LitUUID:
		if len(l.Text) > 14 && l.Text[14] == '1' {
			return types.TimeuuidType
		}
		return types.UUIDType
	case types.LitHex:
		return types.BlobType
	case types.LitDuration:
		return types.DurationType
	}
	return nil
}

// negatedLiteral folds the negation of a number into the number, so that
// it keeps its preferred type: -9000000000 is a bigint.
func negatedLiteral(raw cql.Selectable) cql.Selectable {
	op, ok := raw.(*cql.OpSel)
	if !ok || op.Op != 'n' {
		return raw
	}
	inner := negatedLiteral(op.Left)
	ts, ok := inner.(*cql.TermSel)
	if !ok {
		return raw
	}
	lit, ok := ts.Term.(*cql.Literal)
	if !ok || lit.Kind != types.LitInteger && lit.Kind != types.LitFloat {
		return raw
	}
	text := "-" + lit.Text
	if strings.HasPrefix(lit.Text, "-") {
		text = lit.Text[1:]
	}
	return &cql.TermSel{Term: &cql.Literal{Kind: lit.Kind, Text: text}}
}

// prepareFuncSelector prepares a native scalar function in a selection.
// Its arguments are selectors, untyped constants (of their preferred type
// unless the function takes another), bind markers and null.
func prepareFuncSelector(t *Table, name string, r *cql.FuncSel, vs *vars) (selector, error) {
	args := make([]fnArg, len(r.Args))
	sels := make([]selector, len(r.Args))
	terms := make([]cql.Term, len(r.Args))
	for i, raw := range r.Args {
		raw = negatedLiteral(raw)
		if ts, ok := raw.(*cql.TermSel); ok {
			switch term := ts.Term.(type) {
			case *cql.Literal:
				args[i] = fnArg{typ: literalType(term), lit: true}
				terms[i] = term
				continue
			case *cql.Marker, *cql.Null:
				terms[i] = term
				continue
			case *cql.Cast:
				typ, err := vs.parseType(term.Type)
				if err != nil {
					return selector{}, invalidf("%v", err)
				}
				args[i] = fnArg{typ: typ}
				terms[i] = term
				continue
			}
		}
		s, err := prepareSelector(t, raw, vs)
		if err != nil {
			return selector{}, err
		}
		if s.kind >= selCount && s.kind <= selAvg {
			return selector{}, invalidf("Aggregates are not supported as arguments of function %s", name)
		}
		sels[i] = s
		args[i] = fnArg{typ: s.typ}
	}
	fn, err := resolveScalar(name, args, nil)
	if err != nil {
		return selector{}, err
	}
	names := make([]string, len(r.Args))
	for i, raw := range terms {
		if raw == nil {
			names[i] = sels[i].name
			continue
		}
		var tt term
		switch term := raw.(type) {
		case *cql.Literal:
			names[i] = term.Text
			if term.Kind == types.LitString {
				names[i] = "'" + strings.ReplaceAll(term.Text, "'", "''") + "'"
			}
			tt, err = vs.prepareTerm(term, names[i], fn.args[i])
		case *cql.Marker:
			names[i] = "?"
			tt, err = vs.prepareTerm(term, fmt.Sprintf("arg%d", i), fn.args[i])
		case *cql.Cast:
			names[i] = termText(term)
			tt, err = vs.prepareTerm(term, fmt.Sprintf("arg%d", i), fn.args[i])
		default:
			names[i] = "null"
			tt, err = vs.prepareTerm(term, "null", fn.args[i])
		}
		if err != nil {
			return selector{}, err
		}
		sels[i] = selector{kind: selTerm, name: names[i], typ: fn.args[i], t: tt}
	}
	return selector{kind: selFunc, name: fn.name + "(" + strings.Join(names, ", ") + ")", typ: fn.ret, fn: fn, args: sels}, nil
}
