package orc

import (
	"math"
	"math/big"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wgzhao/orc-go/proto"
)

const maxStringStatLength = 1024

type statisticsMap map[int]ColumnStatistics

func NewColumnStatistics(category Category) ColumnStatistics {
	switch category {
	case CategoryByte, CategoryShort, CategoryInt, CategoryLong:
		return NewIntegerStatistics()
	case CategoryFloat, CategoryDouble:
		return NewDoubleStatistics()
	case CategoryString, CategoryVarchar, CategoryChar:
		return NewStringStatistics()
	case CategoryBoolean:
		return NewBucketStatistics()
	case CategoryTimestamp, CategoryTimestampInstant:
		return NewTimestampStatistics()
	case CategoryDate:
		return NewDateStatistics()
	case CategoryDecimal:
		return NewDecimalStatistics()
	case CategoryBinary:
		return NewBinaryStatistics()
	default:
		return NewBaseStatistics()
	}
}

func (e statisticsMap) add(id int, stats ColumnStatistics) {
	if _, ok := e[id]; ok {
		e[id].Merge(stats)
	} else {
		e[id] = stats
	}
}

func (e statisticsMap) reset() {
	for k := range e {
		delete(e, k)
	}
}

func (e statisticsMap) statistics() []*proto.ColumnStatistics {
	if len(e) == 0 {
		return []*proto.ColumnStatistics{}
	}
	maxID := -1
	for id := range e {
		if id > maxID {
			maxID = id
		}
	}
	if maxID < 0 {
		return []*proto.ColumnStatistics{}
	}
	statistics := make([]*proto.ColumnStatistics, maxID+1)
	for id := range e {
		if id >= 0 {
			statistics[id] = e[id].Statistics()
		}
	}
	for i := range statistics {
		if statistics[i] == nil {
			statistics[i] = NewBaseStatistics().Statistics()
		}
	}
	return statistics
}

func (e statisticsMap) merge(other statisticsMap) {
	for i := range other {
		if _, ok := e[i]; ok {
			e[i].Merge(other[i])
		} else {
			e[i] = other[i]
		}
	}
}

func (e statisticsMap) forEach(fn func(i int, c ColumnStatistics)) {
	ids := make([]int, 0, len(e))
	for id := range e {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	for _, id := range ids {
		fn(id, e[id])
	}
}

type ColumnStatistics interface {
	Statistics() *proto.ColumnStatistics
	Add(value interface{})
	Merge(other ColumnStatistics)
	Reset()
}

type BaseStatistics struct {
	*proto.ColumnStatistics
}

func NewBaseStatistics() BaseStatistics {
	var hasNull bool
	var numValues uint64
	return BaseStatistics{
		&proto.ColumnStatistics{
			NumberOfValues: &numValues,
			HasNull:        &hasNull,
		},
	}
}

func (b BaseStatistics) recordPresent(present bool) {
	if !present {
		*b.HasNull = true
		return
	}
	*b.ColumnStatistics.NumberOfValues = b.GetNumberOfValues() + 1
}

func (b BaseStatistics) Add(value interface{}) {
	b.recordPresent(value != nil)
}

func baseStatisticsOf(other ColumnStatistics) (BaseStatistics, bool) {
	switch o := other.(type) {
	case BaseStatistics:
		return o, true
	case *BaseStatistics:
		if o != nil {
			return *o, true
		}
	case *IntegerStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *DoubleStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *StringStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *BucketStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *TimestampStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *DateStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *DecimalStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	case *BinaryStatistics:
		if o != nil {
			return o.BaseStatistics, true
		}
	}
	return BaseStatistics{}, false
}

func (b BaseStatistics) Merge(other ColumnStatistics) {
	bs, ok := baseStatisticsOf(other)
	if !ok {
		return
	}
	*b.NumberOfValues = b.GetNumberOfValues() + bs.GetNumberOfValues()
	if bs.GetHasNull() {
		*b.HasNull = true
	}
}

func (b BaseStatistics) Statistics() *proto.ColumnStatistics {
	return b.ColumnStatistics
}

type IntegerStatistics struct {
	BaseStatistics
	minSet      bool
	sumOverflow bool
}

func addInt64Checked(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, false
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, false
	}
	return a + b, true
}

func (i *IntegerStatistics) addSum(delta int64) {
	if i.sumOverflow {
		return
	}
	if i.IntStatistics.Sum == nil {
		if i.GetNumberOfValues() > 0 {
			i.sumOverflow = true
			return
		}
		zero := int64(0)
		i.IntStatistics.Sum = &zero
	}
	sum, ok := addInt64Checked(*i.IntStatistics.Sum, delta)
	if !ok {
		i.sumOverflow = true
		i.IntStatistics.Sum = nil
		return
	}
	*i.IntStatistics.Sum = sum
}

func (i *IntegerStatistics) Merge(other ColumnStatistics) {
	if i == nil || i.ColumnStatistics == nil || i.IntStatistics == nil {
		return
	}
	is, ok := other.(*IntegerStatistics)
	if !ok || is == nil || is.ColumnStatistics == nil {
		return
	}
	if is.IntStatistics != nil {
		if is.IntStatistics.Maximum != nil && (i.IntStatistics.Maximum == nil || *is.IntStatistics.Maximum > *i.IntStatistics.Maximum) {
			v := *is.IntStatistics.Maximum
			i.IntStatistics.Maximum = &v
		}
		if is.IntStatistics.Minimum != nil && (i.IntStatistics.Minimum == nil || *is.IntStatistics.Minimum < *i.IntStatistics.Minimum) {
			v := *is.IntStatistics.Minimum
			i.IntStatistics.Minimum = &v
			i.minSet = true
		}
		if is.sumOverflow || (is.IntStatistics.Sum == nil && is.GetNumberOfValues() > 0) {
			i.sumOverflow = true
			i.IntStatistics.Sum = nil
		} else if is.IntStatistics.Sum != nil {
			i.addSum(*is.IntStatistics.Sum)
		}
	} else if is.GetNumberOfValues() > 0 {
		i.sumOverflow = true
		i.IntStatistics.Sum = nil
	}
	i.BaseStatistics.Merge(is.BaseStatistics)
}

func (i *IntegerStatistics) AddInt64(val int64) {
	if i.IntStatistics.Maximum == nil || val > *i.IntStatistics.Maximum {
		valCopy := val
		i.IntStatistics.Maximum = &valCopy
	}
	if i.IntStatistics.Minimum == nil || val < *i.IntStatistics.Minimum {
		valCopy := val
		i.IntStatistics.Minimum = &valCopy
		i.minSet = true
	}
	i.addSum(val)
	i.recordPresent(true)
}

func (i *IntegerStatistics) Add(value interface{}) {
	var val int64
	var ok bool
	switch v := value.(type) {
	case int64:
		val, ok = v, true
	case int32:
		val, ok = int64(v), true
	case int16:
		val, ok = int64(v), true
	case int8:
		val, ok = int64(v), true
	case int:
		val, ok = int64(v), true
	case uint8:
		val, ok = int64(v), true
	case uint16:
		val, ok = int64(v), true
	case uint32:
		val, ok = int64(v), true
	case uint64:
		if v <= uint64(^uint64(0)>>1) {
			val, ok = int64(v), true
		}
	}
	if ok {
		if i.IntStatistics.Maximum == nil || val > *i.IntStatistics.Maximum {
			valCopy := val
			i.IntStatistics.Maximum = &valCopy
		}
		if i.IntStatistics.Minimum == nil || val < *i.IntStatistics.Minimum {
			valCopy := val
			i.IntStatistics.Minimum = &valCopy
			i.minSet = true
		}
		i.addSum(val)
	}
	i.BaseStatistics.Add(value)
}

func (i *IntegerStatistics) Statistics() *proto.ColumnStatistics {
	return i.ColumnStatistics
}

func (i *IntegerStatistics) Reset() {
	*i = *NewIntegerStatistics()
}

func NewIntegerStatistics() *IntegerStatistics {
	base := NewBaseStatistics()
	var sumValue int64
	base.IntStatistics = &proto.IntegerStatistics{
		Sum: &sumValue,
	}
	return &IntegerStatistics{
		BaseStatistics: base,
	}
}

// DoubleStatistics tracks min, max, and sum for float and double columns.
// Per the Apache ORC specification, NaN values do not update min/max and
// invalidate sum; non-finite sums (NaN or ±Inf) clear Sum to nil.
type DoubleStatistics struct {
	BaseStatistics
	sumInvalid bool
}

func NewDoubleStatistics() *DoubleStatistics {
	base := NewBaseStatistics()
	base.DoubleStatistics = &proto.DoubleStatistics{}
	return &DoubleStatistics{
		BaseStatistics: base,
	}
}

func (d *DoubleStatistics) addSum(delta float64) {
	if d.sumInvalid {
		return
	}
	if math.IsNaN(delta) || math.IsInf(delta, 0) {
		d.sumInvalid = true
		d.DoubleStatistics.Sum = nil
		return
	}
	if d.DoubleStatistics.Sum == nil {
		if d.GetNumberOfValues() > 0 {
			d.sumInvalid = true
			return
		}
		v := delta
		d.DoubleStatistics.Sum = &v
		return
	}
	sum := *d.DoubleStatistics.Sum + delta
	if math.IsNaN(sum) || math.IsInf(sum, 0) {
		d.sumInvalid = true
		d.DoubleStatistics.Sum = nil
		return
	}
	*d.DoubleStatistics.Sum = sum
}

func (d *DoubleStatistics) AddFloat64(val float64) {
	if math.IsNaN(val) {
		d.sumInvalid = true
		d.DoubleStatistics.Sum = nil
		d.recordPresent(true)
		return
	}
	if d.DoubleStatistics.Maximum == nil || val > *d.DoubleStatistics.Maximum {
		v := val
		d.DoubleStatistics.Maximum = &v
	}
	if d.DoubleStatistics.Minimum == nil || val < *d.DoubleStatistics.Minimum {
		v := val
		d.DoubleStatistics.Minimum = &v
	}
	d.addSum(val)
	d.recordPresent(true)
}

func (d *DoubleStatistics) Add(value interface{}) {
	switch v := value.(type) {
	case float64:
		d.AddFloat64(v)
	case float32:
		d.AddFloat64(float64(v))
	case Double:
		d.AddFloat64(float64(v))
	case Float:
		d.AddFloat64(float64(v))
	default:
		d.BaseStatistics.Add(value)
	}
}

func (d *DoubleStatistics) Merge(other ColumnStatistics) {
	if d == nil || d.ColumnStatistics == nil || d.DoubleStatistics == nil {
		return
	}
	od, ok := other.(*DoubleStatistics)
	if !ok || od == nil || od.ColumnStatistics == nil {
		return
	}
	if od.DoubleStatistics != nil {
		if od.DoubleStatistics.Maximum != nil && !math.IsNaN(*od.DoubleStatistics.Maximum) {
			if d.DoubleStatistics.Maximum == nil || *od.DoubleStatistics.Maximum > *d.DoubleStatistics.Maximum {
				v := *od.DoubleStatistics.Maximum
				d.DoubleStatistics.Maximum = &v
			}
		}
		if od.DoubleStatistics.Minimum != nil && !math.IsNaN(*od.DoubleStatistics.Minimum) {
			if d.DoubleStatistics.Minimum == nil || *od.DoubleStatistics.Minimum < *d.DoubleStatistics.Minimum {
				v := *od.DoubleStatistics.Minimum
				d.DoubleStatistics.Minimum = &v
			}
		}
		if od.sumInvalid || (od.DoubleStatistics.Sum == nil && od.GetNumberOfValues() > 0) {
			d.sumInvalid = true
			d.DoubleStatistics.Sum = nil
		} else if od.DoubleStatistics.Sum != nil {
			d.addSum(*od.DoubleStatistics.Sum)
		}
	} else if od.GetNumberOfValues() > 0 {
		d.sumInvalid = true
		d.DoubleStatistics.Sum = nil
	}
	d.BaseStatistics.Merge(od.BaseStatistics)
}

func (d *DoubleStatistics) Statistics() *proto.ColumnStatistics {
	return d.ColumnStatistics
}

func (d *DoubleStatistics) Reset() {
	*d = *NewDoubleStatistics()
}

type StringStatistics struct {
	BaseStatistics
	minSet      bool
	maxSet      bool
	sumOverflow bool
}

func NewStringStatistics() *StringStatistics {
	base := NewBaseStatistics()
	var sumValue int64
	base.StringStatistics = &proto.StringStatistics{
		Sum: &sumValue,
	}
	return &StringStatistics{
		BaseStatistics: base,
	}
}

func truncateLowerBound(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func truncateUpperBound(s string, maxBytes int) (string, bool) {
	prefix := truncateLowerBound(s, maxBytes)
	for len(prefix) > 0 {
		r, size := utf8.DecodeLastRuneInString(prefix)
		base := prefix[:len(prefix)-size]
		if r == utf8.RuneError && size == 1 {
			prefix = base
			continue
		}
		next := r + 1
		if next >= 0xD800 && next <= 0xDFFF {
			next = 0xE000
		}
		if next <= utf8.MaxRune && len(base)+utf8.RuneLen(next) <= maxBytes {
			return base + string(next), true
		}
		prefix = base
	}
	return "", false
}

func (s *StringStatistics) addSum(delta int64) {
	if s.sumOverflow {
		return
	}
	if s.StringStatistics.Sum == nil {
		if s.GetNumberOfValues() > 0 {
			s.sumOverflow = true
			return
		}
		zero := int64(0)
		s.StringStatistics.Sum = &zero
	}
	sum, ok := addInt64Checked(*s.StringStatistics.Sum, delta)
	if !ok {
		s.sumOverflow = true
		s.StringStatistics.Sum = nil
		return
	}
	*s.StringStatistics.Sum = sum
}

func (s *StringStatistics) currentMin() (val string, ok bool) {
	if s.StringStatistics.Minimum != nil {
		return *s.StringStatistics.Minimum, true
	}
	if s.StringStatistics.LowerBound != nil {
		return *s.StringStatistics.LowerBound, true
	}
	return "", false
}

func (s *StringStatistics) currentMax() (val string, ok bool) {
	if s.StringStatistics.Maximum != nil {
		return *s.StringStatistics.Maximum, true
	}
	if s.StringStatistics.UpperBound != nil {
		return *s.StringStatistics.UpperBound, true
	}
	return "", false
}

func (s *StringStatistics) updateMin(val string) {
	cur, hasCur := s.currentMin()
	if (!s.minSet && !hasCur) || (hasCur && val < cur) {
		s.minSet = true
		if len(val) <= maxStringStatLength {
			v := val
			s.StringStatistics.Minimum = &v
			s.StringStatistics.LowerBound = nil
		} else {
			v := truncateLowerBound(val, maxStringStatLength)
			s.StringStatistics.Minimum = nil
			s.StringStatistics.LowerBound = &v
		}
	}
}

func (s *StringStatistics) updateMax(val string) {
	cur, hasCur := s.currentMax()
	if (!s.maxSet && !hasCur) || (hasCur && val > cur) {
		s.maxSet = true
		if len(val) <= maxStringStatLength {
			v := val
			s.StringStatistics.Maximum = &v
			s.StringStatistics.UpperBound = nil
		} else {
			s.StringStatistics.Maximum = nil
			if ub, ok := truncateUpperBound(val, maxStringStatLength); ok {
				s.StringStatistics.UpperBound = &ub
			} else {
				s.StringStatistics.UpperBound = nil
			}
		}
	}
}

func (s *StringStatistics) Merge(other ColumnStatistics) {
	if s == nil || s.ColumnStatistics == nil || s.StringStatistics == nil {
		return
	}
	ss, ok := other.(*StringStatistics)
	if !ok || ss == nil || ss.ColumnStatistics == nil {
		return
	}
	if ss.StringStatistics != nil {
		if ss.StringStatistics.Minimum != nil {
			s.updateMin(*ss.StringStatistics.Minimum)
		} else if ss.StringStatistics.LowerBound != nil {
			cur, hasCur := s.currentMin()
			if (!s.minSet && !hasCur) || (hasCur && *ss.StringStatistics.LowerBound <= cur) {
				v := *ss.StringStatistics.LowerBound
				s.StringStatistics.Minimum = nil
				s.StringStatistics.LowerBound = &v
				s.minSet = true
			}
		} else if ss.minSet || ss.GetNumberOfValues() > 0 {
			s.StringStatistics.Minimum = nil
			s.StringStatistics.LowerBound = nil
			s.minSet = true
		}
		if ss.StringStatistics.Maximum != nil {
			s.updateMax(*ss.StringStatistics.Maximum)
		} else if ss.StringStatistics.UpperBound != nil {
			cur, hasCur := s.currentMax()
			if (!s.maxSet && !hasCur) || (hasCur && *ss.StringStatistics.UpperBound >= cur) {
				v := *ss.StringStatistics.UpperBound
				s.StringStatistics.Maximum = nil
				s.StringStatistics.UpperBound = &v
				s.maxSet = true
			}
		} else if ss.maxSet || ss.GetNumberOfValues() > 0 {
			s.StringStatistics.Maximum = nil
			s.StringStatistics.UpperBound = nil
			s.maxSet = true
		}
		if ss.sumOverflow || (ss.StringStatistics.Sum == nil && ss.GetNumberOfValues() > 0) {
			s.sumOverflow = true
			s.StringStatistics.Sum = nil
		} else if ss.StringStatistics.Sum != nil {
			s.addSum(*ss.StringStatistics.Sum)
		}
	} else if ss.GetNumberOfValues() > 0 {
		s.StringStatistics.Minimum = nil
		s.StringStatistics.LowerBound = nil
		s.StringStatistics.Maximum = nil
		s.StringStatistics.UpperBound = nil
		s.minSet = true
		s.maxSet = true
		s.sumOverflow = true
		s.StringStatistics.Sum = nil
	}
	s.BaseStatistics.Merge(ss.BaseStatistics)
}

func (s *StringStatistics) Add(value interface{}) {
	if val, ok := value.(string); ok {
		s.updateMin(val)
		s.updateMax(val)
		s.addSum(int64(len(val)))
	}
	s.BaseStatistics.Add(value)
}

// AddBytes updates string statistics from a byte slice without allocating
// unless the value establishes a new minimum or maximum.
func (s *StringStatistics) AddBytes(val []byte) {
	if cur, hasCur := s.currentMax(); (!s.maxSet && !hasCur) || (hasCur && string(val) > cur) {
		s.updateMax(string(val))
	}
	if cur, hasCur := s.currentMin(); (!s.minSet && !hasCur) || (hasCur && string(val) < cur) {
		s.updateMin(string(val))
	}
	s.addSum(int64(len(val)))
	s.recordPresent(true)
}

func (s *StringStatistics) Reset() {
	*s = *NewStringStatistics()
}

func (s *StringStatistics) Statistics() *proto.ColumnStatistics {
	return s.ColumnStatistics
}

type BucketStatistics struct {
	BaseStatistics
}

func NewBucketStatistics() *BucketStatistics {
	base := NewBaseStatistics()
	base.BucketStatistics = &proto.BucketStatistics{Count: []uint64{0}}
	return &BucketStatistics{
		base,
	}
}

func (b *BucketStatistics) AddBool(v bool) {
	if v {
		if len(b.BucketStatistics.Count) == 0 {
			b.BucketStatistics.Count = []uint64{0}
		}
		b.BucketStatistics.Count[0]++
	}
	b.recordPresent(true)
}

func (b *BucketStatistics) Add(value interface{}) {
	if v, ok := value.(bool); ok && v {
		if len(b.BucketStatistics.Count) == 0 {
			b.BucketStatistics.Count = []uint64{0}
		}
		b.BucketStatistics.Count[0]++
	}
	b.BaseStatistics.Add(value)
}

func (b *BucketStatistics) Merge(other ColumnStatistics) {
	ob, ok := other.(*BucketStatistics)
	if !ok {
		return
	}
	if len(b.BucketStatistics.Count) == 0 {
		b.BucketStatistics.Count = []uint64{0}
	}
	if len(ob.BucketStatistics.Count) > 0 {
		b.BucketStatistics.Count[0] += ob.BucketStatistics.Count[0]
	}
	b.BaseStatistics.Merge(ob.BaseStatistics)
}

func (b *BucketStatistics) Reset() {
	*b = *NewBucketStatistics()
}

// DateStatistics tracks min and max days since Unix epoch (1970-01-01) for date columns.
type DateStatistics struct {
	BaseStatistics
}

func NewDateStatistics() *DateStatistics {
	base := NewBaseStatistics()
	base.DateStatistics = &proto.DateStatistics{}
	return &DateStatistics{
		BaseStatistics: base,
	}
}

func dateDaysSinceEpoch(t time.Time) int32 {
	return int32(time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).Unix() / 86400)
}

func (d *DateStatistics) AddDays(days int32) {
	if d.DateStatistics.Maximum == nil || days > *d.DateStatistics.Maximum {
		v := days
		d.DateStatistics.Maximum = &v
	}
	if d.DateStatistics.Minimum == nil || days < *d.DateStatistics.Minimum {
		v := days
		d.DateStatistics.Minimum = &v
	}
	d.recordPresent(true)
}

func (d *DateStatistics) AddDate(t time.Time) {
	d.AddDays(dateDaysSinceEpoch(t))
}

func (d *DateStatistics) Add(value interface{}) {
	switch v := value.(type) {
	case time.Time:
		d.AddDate(v)
	case Date:
		d.AddDate(v.Time)
	default:
		d.BaseStatistics.Add(value)
	}
}

func (d *DateStatistics) Merge(other ColumnStatistics) {
	if d == nil || d.ColumnStatistics == nil || d.DateStatistics == nil {
		return
	}
	od, ok := other.(*DateStatistics)
	if !ok || od == nil || od.ColumnStatistics == nil {
		return
	}
	if od.DateStatistics != nil {
		if od.DateStatistics.Maximum != nil && (d.DateStatistics.Maximum == nil || *od.DateStatistics.Maximum > *d.DateStatistics.Maximum) {
			v := *od.DateStatistics.Maximum
			d.DateStatistics.Maximum = &v
		}
		if od.DateStatistics.Minimum != nil && (d.DateStatistics.Minimum == nil || *od.DateStatistics.Minimum < *d.DateStatistics.Minimum) {
			v := *od.DateStatistics.Minimum
			d.DateStatistics.Minimum = &v
		}
	}
	d.BaseStatistics.Merge(od.BaseStatistics)
}

func (d *DateStatistics) Statistics() *proto.ColumnStatistics {
	return d.ColumnStatistics
}

func (d *DateStatistics) Reset() {
	*d = *NewDateStatistics()
}

// DecimalStatistics tracks exact numeric min, max, and sum for decimal columns.
type DecimalStatistics struct {
	BaseStatistics
	minInt      *big.Int
	minScale    int64
	minDirty    bool
	maxInt      *big.Int
	maxScale    int64
	maxDirty    bool
	sumInt      *big.Int
	sumScale    int64
	sumDirty    bool
	sumOverflow bool
}

func NewDecimalStatistics() *DecimalStatistics {
	base := NewBaseStatistics()
	base.DecimalStatistics = &proto.DecimalStatistics{}
	return &DecimalStatistics{
		BaseStatistics: base,
	}
}

var bigTen = big.NewInt(10)

func decimalToRat(d Decimal) *big.Rat {
	if d.Int == nil {
		return new(big.Rat)
	}
	if d.Scale == 0 {
		return new(big.Rat).SetInt(d.Int)
	}
	if d.Scale > 0 {
		return new(big.Rat).SetFrac(d.Int, scaleToDenominator(d.Scale))
	}
	mul := scaleToDenominator(-d.Scale)
	return new(big.Rat).SetInt(new(big.Int).Mul(d.Int, mul))
}

func compareDecimals(aInt *big.Int, aScale int64, bInt *big.Int, bScale int64) int {
	if aScale == bScale {
		return aInt.Cmp(bInt)
	}
	sa, sb := aInt.Sign(), bInt.Sign()
	if sa != sb {
		if sa < sb {
			return -1
		}
		return 1
	}
	if sa == 0 {
		return 0
	}
	var scaled big.Int
	if aScale < bScale {
		scaled.Mul(aInt, scaleToDenominator(bScale-aScale))
		return scaled.Cmp(bInt)
	}
	scaled.Mul(bInt, scaleToDenominator(aScale-bScale))
	return aInt.Cmp(&scaled)
}

func parseDecimalString(s string) (Decimal, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return Decimal{}, false
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	var scale int64
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		scale = int64(len(s) - dot - 1)
		s = s[:dot] + s[dot+1:]
	}
	if s == "" {
		return Decimal{}, false
	}
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return Decimal{}, false
	}
	if neg {
		v.Neg(v)
	}
	return Decimal{Int: v, Scale: scale}, true
}

func (d *DecimalStatistics) flushStrings() {
	if d == nil || d.DecimalStatistics == nil {
		return
	}
	if d.minDirty && d.minInt != nil {
		s := Decimal{Int: d.minInt, Scale: d.minScale}.String()
		d.DecimalStatistics.Minimum = &s
		d.minDirty = false
	}
	if d.maxDirty && d.maxInt != nil {
		s := Decimal{Int: d.maxInt, Scale: d.maxScale}.String()
		d.DecimalStatistics.Maximum = &s
		d.maxDirty = false
	}
	if d.sumDirty && !d.sumOverflow && d.sumInt != nil {
		s := Decimal{Int: d.sumInt, Scale: d.sumScale}.String()
		d.DecimalStatistics.Sum = &s
		d.sumDirty = false
	}
}

func (d *DecimalStatistics) addSumDecimal(val Decimal) {
	if d.sumOverflow || val.Int == nil {
		return
	}
	if d.sumInt == nil {
		if d.GetNumberOfValues() > 0 && d.DecimalStatistics.Sum == nil {
			d.sumOverflow = true
			return
		}
		if d.DecimalStatistics.Sum != nil {
			parsed, ok := parseDecimalString(*d.DecimalStatistics.Sum)
			if !ok {
				d.sumOverflow = true
				d.DecimalStatistics.Sum = nil
				d.sumDirty = false
				return
			}
			d.sumInt = parsed.Int
			d.sumScale = parsed.Scale
		} else {
			d.sumInt = new(big.Int).Set(val.Int)
			d.sumScale = val.Scale
			if !decimalFitsPrecision(d.sumInt, maxPrecision) {
				d.sumOverflow = true
				d.sumInt = nil
				d.DecimalStatistics.Sum = nil
				d.sumDirty = false
				return
			}
			d.sumDirty = true
			return
		}
	}
	if val.Scale == d.sumScale {
		d.sumInt.Add(d.sumInt, val.Int)
	} else if val.Scale > d.sumScale {
		d.sumInt.Mul(d.sumInt, scaleToDenominator(val.Scale-d.sumScale))
		d.sumScale = val.Scale
		d.sumInt.Add(d.sumInt, val.Int)
	} else {
		var addInt big.Int
		addInt.Mul(val.Int, scaleToDenominator(d.sumScale-val.Scale))
		d.sumInt.Add(d.sumInt, &addInt)
	}
	if !decimalFitsPrecision(d.sumInt, maxPrecision) {
		d.sumOverflow = true
		d.sumInt = nil
		d.DecimalStatistics.Sum = nil
		d.sumDirty = false
		return
	}
	d.sumDirty = true
}

func (d *DecimalStatistics) ensureBoundsLoaded() {
	if d.minInt == nil && d.DecimalStatistics.Minimum != nil {
		if parsed, ok := parseDecimalString(*d.DecimalStatistics.Minimum); ok {
			d.minInt = parsed.Int
			d.minScale = parsed.Scale
		}
	}
	if d.maxInt == nil && d.DecimalStatistics.Maximum != nil {
		if parsed, ok := parseDecimalString(*d.DecimalStatistics.Maximum); ok {
			d.maxInt = parsed.Int
			d.maxScale = parsed.Scale
		}
	}
}

func (d *DecimalStatistics) AddDecimal(val Decimal) {
	if val.Int == nil {
		d.recordPresent(false)
		return
	}
	d.ensureBoundsLoaded()
	if d.minInt == nil || compareDecimals(val.Int, val.Scale, d.minInt, d.minScale) < 0 {
		if d.minInt == nil {
			d.minInt = new(big.Int)
		}
		d.minInt.Set(val.Int)
		d.minScale = val.Scale
		d.minDirty = true
	}
	if d.maxInt == nil || compareDecimals(val.Int, val.Scale, d.maxInt, d.maxScale) > 0 {
		if d.maxInt == nil {
			d.maxInt = new(big.Int)
		}
		d.maxInt.Set(val.Int)
		d.maxScale = val.Scale
		d.maxDirty = true
	}
	d.addSumDecimal(val)
	d.recordPresent(true)
}

func (d *DecimalStatistics) Add(value interface{}) {
	switch v := value.(type) {
	case Decimal:
		d.AddDecimal(v)
	case *Decimal:
		if v == nil {
			d.BaseStatistics.Add(nil)
			return
		}
		d.AddDecimal(*v)
	default:
		d.BaseStatistics.Add(value)
	}
}

func (d *DecimalStatistics) Merge(other ColumnStatistics) {
	if d == nil || d.ColumnStatistics == nil || d.DecimalStatistics == nil {
		return
	}
	od, ok := other.(*DecimalStatistics)
	if !ok || od == nil || od.ColumnStatistics == nil {
		return
	}
	d.ensureBoundsLoaded()
	if od.DecimalStatistics != nil {
		od.ensureBoundsLoaded()
		if od.minInt != nil {
			if d.minInt == nil || compareDecimals(od.minInt, od.minScale, d.minInt, d.minScale) < 0 {
				if d.minInt == nil {
					d.minInt = new(big.Int)
				}
				d.minInt.Set(od.minInt)
				d.minScale = od.minScale
				d.minDirty = true
			}
		}
		if od.maxInt != nil {
			if d.maxInt == nil || compareDecimals(od.maxInt, od.maxScale, d.maxInt, d.maxScale) > 0 {
				if d.maxInt == nil {
					d.maxInt = new(big.Int)
				}
				d.maxInt.Set(od.maxInt)
				d.maxScale = od.maxScale
				d.maxDirty = true
			}
		}
		if od.sumOverflow || (od.sumInt == nil && od.DecimalStatistics.Sum == nil && od.GetNumberOfValues() > 0) {
			d.sumOverflow = true
			d.sumInt = nil
			d.DecimalStatistics.Sum = nil
			d.sumDirty = false
		} else if od.sumInt != nil {
			d.addSumDecimal(Decimal{Int: od.sumInt, Scale: od.sumScale})
		} else if od.DecimalStatistics.Sum != nil {
			if parsed, ok := parseDecimalString(*od.DecimalStatistics.Sum); ok {
				d.addSumDecimal(parsed)
			} else {
				d.sumOverflow = true
				d.sumInt = nil
				d.DecimalStatistics.Sum = nil
				d.sumDirty = false
			}
		}
	} else if od.GetNumberOfValues() > 0 {
		d.sumOverflow = true
		d.sumInt = nil
		d.DecimalStatistics.Sum = nil
		d.sumDirty = false
	}
	d.BaseStatistics.Merge(od.BaseStatistics)
	d.flushStrings()
}

func (d *DecimalStatistics) Statistics() *proto.ColumnStatistics {
	d.flushStrings()
	return d.ColumnStatistics
}

func (d *DecimalStatistics) Reset() {
	*d = *NewDecimalStatistics()
}

// BinaryStatistics tracks total byte length for binary columns.
type BinaryStatistics struct {
	BaseStatistics
	sumOverflow bool
}

func NewBinaryStatistics() *BinaryStatistics {
	base := NewBaseStatistics()
	var sumValue int64
	base.BinaryStatistics = &proto.BinaryStatistics{
		Sum: &sumValue,
	}
	return &BinaryStatistics{
		BaseStatistics: base,
	}
}

func (b *BinaryStatistics) addSum(delta int64) {
	if b.sumOverflow {
		return
	}
	if b.BinaryStatistics.Sum == nil {
		if b.GetNumberOfValues() > 0 {
			b.sumOverflow = true
			return
		}
		zero := int64(0)
		b.BinaryStatistics.Sum = &zero
	}
	sum, ok := addInt64Checked(*b.BinaryStatistics.Sum, delta)
	if !ok {
		b.sumOverflow = true
		b.BinaryStatistics.Sum = nil
		return
	}
	*b.BinaryStatistics.Sum = sum
}

func (b *BinaryStatistics) AddBytes(val []byte) {
	b.addSum(int64(len(val)))
	b.recordPresent(true)
}

func (b *BinaryStatistics) Add(value interface{}) {
	if v, ok := value.([]byte); ok {
		b.AddBytes(v)
		return
	}
	b.BaseStatistics.Add(value)
}

func (b *BinaryStatistics) Merge(other ColumnStatistics) {
	if b == nil || b.ColumnStatistics == nil || b.BinaryStatistics == nil {
		return
	}
	ob, ok := other.(*BinaryStatistics)
	if !ok || ob == nil || ob.ColumnStatistics == nil {
		return
	}
	if ob.BinaryStatistics != nil {
		if ob.sumOverflow || (ob.BinaryStatistics.Sum == nil && ob.GetNumberOfValues() > 0) {
			b.sumOverflow = true
			b.BinaryStatistics.Sum = nil
		} else if ob.BinaryStatistics.Sum != nil {
			b.addSum(*ob.BinaryStatistics.Sum)
		}
	} else if ob.GetNumberOfValues() > 0 {
		b.sumOverflow = true
		b.BinaryStatistics.Sum = nil
	}
	b.BaseStatistics.Merge(ob.BaseStatistics)
}

func (b *BinaryStatistics) Statistics() *proto.ColumnStatistics {
	return b.ColumnStatistics
}

func (b *BinaryStatistics) Reset() {
	*b = *NewBinaryStatistics()
}

type TimestampStatistics struct {
	BaseStatistics
	minSet bool
	maxSet bool
}

func NewTimestampStatistics() *TimestampStatistics {
	base := NewBaseStatistics()
	base.TimestampStatistics = &proto.TimestampStatistics{}
	return &TimestampStatistics{
		BaseStatistics: base,
	}
}

func (i *TimestampStatistics) Merge(other ColumnStatistics) {
	if i == nil || i.ColumnStatistics == nil || i.TimestampStatistics == nil {
		return
	}
	is, ok := other.(*TimestampStatistics)
	if !ok || is == nil || is.ColumnStatistics == nil || is.TimestampStatistics == nil {
		return
	}
	if is.TimestampStatistics.Maximum != nil && (!i.maxSet || *is.TimestampStatistics.Maximum > i.TimestampStatistics.GetMaximum()) {
		v := *is.TimestampStatistics.Maximum
		vUTC := is.TimestampStatistics.GetMaximumUtc()
		i.TimestampStatistics.Maximum = &v
		i.TimestampStatistics.MaximumUtc = &vUTC
		i.maxSet = true
	}
	if is.TimestampStatistics.Minimum != nil && (!i.minSet || *is.TimestampStatistics.Minimum < i.TimestampStatistics.GetMinimum()) {
		v := *is.TimestampStatistics.Minimum
		vUTC := is.TimestampStatistics.GetMinimumUtc()
		i.TimestampStatistics.Minimum = &v
		i.TimestampStatistics.MinimumUtc = &vUTC
		i.minSet = true
	}
	i.BaseStatistics.Merge(is.BaseStatistics)
}

// timestampStatMillis converts val to conservative millisecond lower/upper
// bounds using exact nanosecond precision (avoiding sub-microsecond truncation
// and UnixNano year-range overflow).
func timestampStatMillis(val time.Time) (minMs, maxMs int64) {
	sec := val.Unix()
	nsec := int64(val.Nanosecond()) // always in [0, 999_999_999]
	ms := sec*1000 + nsec/1_000_000
	minMs = ms
	maxMs = ms
	if nsec%1_000_000 != 0 {
		maxMs++
	}
	return minMs, maxMs
}

func (i *TimestampStatistics) AddTime(val time.Time) {
	minMs, maxMs := timestampStatMillis(val)
	if !i.maxSet || maxMs > i.TimestampStatistics.GetMaximum() {
		v := maxMs
		vUTC := maxMs
		i.TimestampStatistics.Maximum = &v
		i.TimestampStatistics.MaximumUtc = &vUTC
		i.maxSet = true
	}
	if !i.minSet || minMs < i.TimestampStatistics.GetMinimum() {
		v := minMs
		vUTC := minMs
		i.TimestampStatistics.Minimum = &v
		i.TimestampStatistics.MinimumUtc = &vUTC
		i.minSet = true
	}
	i.recordPresent(true)
}

func (i *TimestampStatistics) Add(value interface{}) {
	if val, ok := value.(time.Time); ok {
		i.AddTime(val)
		return
	}
	i.BaseStatistics.Add(value)
}

func (i *TimestampStatistics) Statistics() *proto.ColumnStatistics {
	return i.ColumnStatistics
}

func (i *TimestampStatistics) Reset() {
	*i = *NewTimestampStatistics()
}
