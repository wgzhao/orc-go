package orc

import (
	"io"
	"math/big"
)

// Decimal is a decimal type.
type Decimal struct {
	Int   *big.Int
	Scale int64
}

func NewDecimal(mant *big.Int, scale int64) Decimal {
	return Decimal{
		Int:   mant,
		Scale: scale,
	}
}

func (d Decimal) toRat() *big.Rat {
	var f big.Rat
	if d.Scale < 0 {
		factor := new(big.Int).Exp(big.NewInt(10), new(big.Int).Neg(big.NewInt(d.Scale)), nil)
		f.SetInt(new(big.Int).Mul(d.Int, factor))
		return &f
	}
	f.SetFrac(d.Int, scaleToDenominator(d.Scale))
	return &f
}

func (d Decimal) String() string {
	if d.Int == nil {
		return "0"
	}
	prec := int(d.Scale)
	if prec < 0 {
		prec = 0
	}
	return d.toRat().FloatString(prec)
}

func (d Decimal) Float64() float64 {
	if d.Int == nil {
		return 0
	}
	fl, _ := d.toRat().Float64()
	return fl
}

func (d Decimal) Float32() float32 {
	if d.Int == nil {
		return 0
	}
	fl, _ := d.toRat().Float32()
	return fl
}

// MarshalJSON implements the json.Marshaller interface.
func (d Decimal) MarshalJSON() ([]byte, error) {
	return []byte(d.String()), nil
}

var (
	pow10Int64 = [19]int64{
		1,
		10,
		100,
		1000,
		10000,
		100000,
		1000000,
		10000000,
		100000000,
		1000000000,
		10000000000,
		100000000000,
		1000000000000,
		10000000000000,
		100000000000000,
		1000000000000000,
		10000000000000000,
		100000000000000000,
		1000000000000000000,
	}
	pow10Big [maxPrecision + 1]*big.Int
	bigOne   = big.NewInt(1)
)

func init() {
	ten := big.NewInt(10)
	pow10Big[0] = big.NewInt(1)
	for i := 1; i <= maxPrecision; i++ {
		pow10Big[i] = new(big.Int).Mul(pow10Big[i-1], ten)
	}
}

func scaleToDenominator(i int64) *big.Int {
	if i <= 0 {
		return bigOne
	}
	if i <= maxPrecision {
		return pow10Big[i]
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(i), nil)
}

// decimalFitsPrecision checks whether |v| < 10^precision without allocating.
func decimalFitsPrecision(v *big.Int, precision int) bool {
	if v == nil || v.Sign() == 0 {
		return true
	}
	if precision <= 0 {
		return false
	}
	if precision < len(pow10Int64) && v.IsInt64() {
		n := v.Int64()
		limit := pow10Int64[precision]
		if n < 0 {
			return n > -limit
		}
		return n < limit
	}
	if precision <= maxPrecision {
		return v.CmpAbs(pow10Big[precision]) < 0
	}
	limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(precision)), nil)
	return v.CmpAbs(limit) < 0
}

// encodeBase128Varint encodes a signed big.Int as an ORC zigzag Base128 varint.
func encodeBase128Varint(w io.ByteWriter, v *big.Int) error {
	if v.IsInt64() {
		n := v.Int64()
		var z uint64
		if n >= 0 {
			z = uint64(n) << 1
		} else {
			// Avoid overflow on math.MinInt64: -n-1 is in [0, math.MaxInt64].
			z = (uint64(-n-1) << 1) | 1
		}
		for z >= 0x80 {
			if err := w.WriteByte(byte(z&0x7f) | 0x80); err != nil {
				return err
			}
			z >>= 7
		}
		return w.WriteByte(byte(z))
	}
	z := zigzagEncodeBigInt(v)
	for {
		b := byte(z.Uint64() & 0x7f)
		z.Rsh(z, 7)
		if z.Sign() > 0 {
			b |= 0x80
		}
		if err := w.WriteByte(b); err != nil {
			return err
		}
		if z.Sign() == 0 {
			return nil
		}
	}
}

func zigzagEncodeBigInt(i *big.Int) *big.Int {
	var z big.Int
	if i.Sign() >= 0 {
		return z.Lsh(i, 1)
	}
	// For negative values, zigzag maps -n to 2*n - 1 without relying on fixed bit-width.
	z.Neg(i)
	z.Lsh(&z, 1)
	return z.Sub(&z, bigOne)
}

// decodeBase128Varint decodes an unbounded Base128 varint
// from r, returning a big.Int or an error.
func decodeBase128Varint(r io.ByteReader) (*big.Int, error) {
	const maxVarintBytes = 256
	var result, part big.Int
	var offset uint
	for i := 0; ; i++ {
		if i >= maxVarintBytes {
			return nil, ErrCorrupt
		}
		nb, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		part.SetUint64(uint64(nb & 0x7f))
		part.Lsh(&part, offset)
		result.Or(&result, &part)
		if (nb & 0x80) == 0 {
			break
		}
		offset += 7
	}
	return zigzagDecodeBigInt(&result), nil
}

func zigzagDecodeBigInt(i *big.Int) *big.Int {
	var rh big.Int
	rh.Rsh(i, 1)
	var lh big.Int
	lh.Neg(i.And(i, big.NewInt(1)))
	var result big.Int
	return result.Xor(&rh, &lh)
}
