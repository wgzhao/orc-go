package orc

import (
	"bytes"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	gproto "google.golang.org/protobuf/proto"

	"github.com/wgzhao/orc-go/proto"
)

func TestExtendedColumnStatisticsEndToEnd(t *testing.T) {
	schema, err := ParseSchema("struct<f:float,d:double,dt:date,dec:decimal(10,2),bin:binary,ts:timestamp>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionSnappy{}))
	if err != nil {
		t.Fatal(err)
	}

	d0 := time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC) // -1
	d1 := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	d2 := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC) // 0
	tsSubMicro := time.Date(1970, 1, 1, 0, 0, 0, 1, time.UTC)

	// Stripe 0 via Write.
	if err := w.Write(float32(-2.5), float64(1.5), d0, NewDecimal(big.NewInt(950), 2), []byte("abc"), tsSubMicro); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(float32(4.0), float64(-3.25), d1, NewDecimal(big.NewInt(1000), 2), []byte{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}

	// Stripe 1 via WriteBatch (verifies WriteBatch populates all extended stats too).
	if err := w.WriteBatch(2, []ColumnData{
		{Floats: []float64{10.5, 0}, Valid: []bool{true, false}},
		{Floats: []float64{2.75, 5.0}},
		{Times: []time.Time{d2, time.Time{}}, Valid: []bool{true, false}},
		{Decimals: []Decimal{NewDecimal(big.NewInt(-250), 2), NewDecimal(big.NewInt(500), 2)}},
		{Bytes: [][]byte{[]byte("hello"), nil}, Valid: []bool{true, false}},
		{Times: []time.Time{time.Date(1969, 12, 31, 23, 59, 59, 500, time.UTC), time.Time{}}, Valid: []bool{true, false}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Footer().GetCalendar(); got != proto.CalendarKind_PROLEPTIC_GREGORIAN {
		t.Fatalf("Footer.Calendar = %v, want PROLEPTIC_GREGORIAN", got)
	}

	stats := r.Footer().GetStatistics()
	if len(stats) != 7 {
		t.Fatalf("Footer.Statistics len = %d, want 7", len(stats))
	}

	// Col 1: float
	fStat := stats[1].GetDoubleStatistics()
	if fStat == nil {
		t.Fatal("expected DoubleStatistics for float column")
	}
	if fStat.GetMinimum() != -2.5 || fStat.GetMaximum() != 10.5 || fStat.GetSum() != 12.0 {
		t.Fatalf("float stats = (%v,%v,%v), want (-2.5,10.5,12.0)", fStat.GetMinimum(), fStat.GetMaximum(), fStat.GetSum())
	}
	if stats[1].GetNumberOfValues() != 3 || !stats[1].GetHasNull() {
		t.Fatalf("float base stats = (num=%d, hasNull=%v), want (3, true)", stats[1].GetNumberOfValues(), stats[1].GetHasNull())
	}

	// Col 2: double
	dStat := stats[2].GetDoubleStatistics()
	if dStat == nil {
		t.Fatal("expected DoubleStatistics for double column")
	}
	if dStat.GetMinimum() != -3.25 || dStat.GetMaximum() != 5.0 || dStat.GetSum() != 6.0 {
		t.Fatalf("double stats = (%v,%v,%v), want (-3.25,5.0,6.0)", dStat.GetMinimum(), dStat.GetMaximum(), dStat.GetSum())
	}

	// Col 3: date
	dtStat := stats[3].GetDateStatistics()
	if dtStat == nil {
		t.Fatal("expected DateStatistics for date column")
	}
	wantD1 := dateDaysSinceEpoch(d1)
	if dtStat.GetMinimum() != -1 || dtStat.GetMaximum() != wantD1 {
		t.Fatalf("date stats = [%d,%d], want [-1,%d]", dtStat.GetMinimum(), dtStat.GetMaximum(), wantD1)
	}

	// Col 4: decimal (numeric comparison: -2.50 < 5.00 < 9.50 < 10.00; sum = 22.00)
	decStat := stats[4].GetDecimalStatistics()
	if decStat == nil {
		t.Fatal("expected DecimalStatistics for decimal column")
	}
	if decStat.GetMinimum() != "-2.50" || decStat.GetMaximum() != "10.00" || decStat.GetSum() != "22.00" {
		t.Fatalf("decimal stats = (%q,%q,%q), want (-2.50,10.00,22.00)", decStat.GetMinimum(), decStat.GetMaximum(), decStat.GetSum())
	}

	// Col 5: binary (len("abc")=3 + len("")=0 + len("hello")=5 => sum=8)
	binStat := stats[5].GetBinaryStatistics()
	if binStat == nil {
		t.Fatal("expected BinaryStatistics for binary column")
	}
	if binStat.GetSum() != 8 || stats[5].GetNumberOfValues() != 3 || !stats[5].GetHasNull() {
		t.Fatalf("binary stats = (sum=%d, num=%d, hasNull=%v), want (8, 3, true)", binStat.GetSum(), stats[5].GetNumberOfValues(), stats[5].GetHasNull())
	}

	// Col 6: timestamp sub-microsecond precision
	tsStat := stats[6].GetTimestampStatistics()
	if tsStat == nil {
		t.Fatal("expected TimestampStatistics for timestamp column")
	}
	// 1969-12-31 23:59:59.000000500 => floor=-1000ms; 1970-01-01 00:00:00.000000001 => ceil=+1ms
	if tsStat.GetMinimumUtc() != -1000 || tsStat.GetMaximumUtc() != 1 {
		t.Fatalf("timestamp stats = [%d,%d], want [-1000,1]", tsStat.GetMinimumUtc(), tsStat.GetMaximumUtc())
	}
}

func TestDoubleStatisticsNaNAndInf(t *testing.T) {
	s := NewDoubleStatistics()
	s.AddFloat64(math.NaN())
	if s.DoubleStatistics.Minimum != nil || s.DoubleStatistics.Maximum != nil || s.DoubleStatistics.Sum != nil {
		t.Fatalf("NaN-only stats should have nil min/max/sum: %+v", s.DoubleStatistics)
	}
	s.AddFloat64(1.5)
	s.AddFloat64(-2.0)
	if s.DoubleStatistics.GetMinimum() != -2.0 || s.DoubleStatistics.GetMaximum() != 1.5 {
		t.Fatalf("min/max after NaN = [%v,%v], want [-2,1.5]", s.DoubleStatistics.GetMinimum(), s.DoubleStatistics.GetMaximum())
	}
	if s.DoubleStatistics.Sum != nil {
		t.Fatalf("Sum must remain nil after NaN, got %v", *s.DoubleStatistics.Sum)
	}

	s2 := NewDoubleStatistics()
	s2.AddFloat64(math.MaxFloat64)
	s2.AddFloat64(math.MaxFloat64)
	if s2.DoubleStatistics.Sum != nil {
		t.Fatalf("Sum must be nil on +Inf overflow, got %v", *s2.DoubleStatistics.Sum)
	}
}

func TestDecimalStatisticsOverflowAndDeserializedMerge(t *testing.T) {
	max38, _ := new(big.Int).SetString(strings.Repeat("9", 38), 10)
	a := NewDecimalStatistics()
	a.AddDecimal(NewDecimal(max38, 0))
	a.AddDecimal(NewDecimal(big.NewInt(1), 0))
	if a.DecimalStatistics.Sum != nil {
		t.Fatalf("expected Sum to be nil on >38-digit overflow, got %q", *a.DecimalStatistics.Sum)
	}

	// Merge two deserialized DecimalStatistics without cached big.Rat fields.
	minA, maxA, sumA := "9.50", "9.50", "9.50"
	minB, maxB, sumB := "10.00", "10.00", "10.00"
	n1 := uint64(1)
	f := false
	da := &DecimalStatistics{
		BaseStatistics: BaseStatistics{
			ColumnStatistics: &proto.ColumnStatistics{
				NumberOfValues:    &n1,
				HasNull:           &f,
				DecimalStatistics: &proto.DecimalStatistics{Minimum: &minA, Maximum: &maxA, Sum: &sumA},
			},
		},
	}
	db := &DecimalStatistics{
		BaseStatistics: BaseStatistics{
			ColumnStatistics: &proto.ColumnStatistics{
				NumberOfValues:    &n1,
				HasNull:           &f,
				DecimalStatistics: &proto.DecimalStatistics{Minimum: &minB, Maximum: &maxB, Sum: &sumB},
			},
		},
	}
	da.Merge(db)
	if da.DecimalStatistics.GetMinimum() != "9.50" || da.DecimalStatistics.GetMaximum() != "10.00" || da.DecimalStatistics.GetSum() != "19.50" {
		t.Fatalf("deserialized decimal merge = (%q,%q,%q), want (9.50,10.00,19.50)",
			da.DecimalStatistics.GetMinimum(), da.DecimalStatistics.GetMaximum(), da.DecimalStatistics.GetSum())
	}
}

func TestStringStatisticsLargeBounds(t *testing.T) {
	s := NewStringStatistics()
	longMin := strings.Repeat("a", 2000)
	longMax := strings.Repeat("中", 600) // 1800 bytes UTF-8
	s.Add(longMin)
	s.Add(longMax)

	if s.StringStatistics.Minimum != nil {
		t.Fatalf("expected Minimum to be nil for >1024-byte string, got len=%d", len(*s.StringStatistics.Minimum))
	}
	if s.StringStatistics.LowerBound == nil || len(*s.StringStatistics.LowerBound) > maxStringStatLength {
		t.Fatalf("invalid LowerBound: %v", s.StringStatistics.LowerBound)
	}
	if *s.StringStatistics.LowerBound > longMin {
		t.Fatalf("LowerBound must be <= actual min")
	}
	if s.StringStatistics.Maximum != nil {
		t.Fatalf("expected Maximum to be nil for >1024-byte string, got len=%d", len(*s.StringStatistics.Maximum))
	}
	if s.StringStatistics.UpperBound == nil || len(*s.StringStatistics.UpperBound) > maxStringStatLength {
		t.Fatalf("invalid UpperBound: %v", s.StringStatistics.UpperBound)
	}
	if !utf8.ValidString(*s.StringStatistics.UpperBound) {
		t.Fatal("UpperBound is not valid UTF-8")
	}
	if *s.StringStatistics.UpperBound <= longMax {
		t.Fatalf("UpperBound must be > actual max")
	}
}

func TestSyncedProtoFieldsRoundTrip(t *testing.T) {
	// Verify newly synced Apache ORC proto fields marshal and unmarshal cleanly.
	minNanos := int32(123456)
	maxNanos := int32(999999)
	bytesOnDisk := uint64(4096)
	minC, maxC, totC := uint64(1), uint64(10), uint64(42)
	sw := "orc-go-test"
	footer := &proto.Footer{
		Calendar:        proto.CalendarKind_PROLEPTIC_GREGORIAN.Enum(),
		SoftwareVersion: &sw,
		Types: []*proto.Type{
			{Kind: proto.Type_STRUCT.Enum(), Subtypes: []uint32{1}, FieldNames: []string{"ts_inst"}},
			{Kind: proto.Type_TIMESTAMP_INSTANT.Enum()},
		},
		Statistics: []*proto.ColumnStatistics{
			{
				BytesOnDisk: &bytesOnDisk,
				CollectionStatistics: &proto.CollectionStatistics{
					MinChildren:   &minC,
					MaxChildren:   &maxC,
					TotalChildren: &totC,
				},
			},
			{
				TimestampStatistics: &proto.TimestampStatistics{
					MinimumNanos: &minNanos,
					MaximumNanos: &maxNanos,
				},
			},
		},
	}
	raw, err := gproto.Marshal(footer)
	if err != nil {
		t.Fatal(err)
	}
	var got proto.Footer
	if err := gproto.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.GetCalendar() != proto.CalendarKind_PROLEPTIC_GREGORIAN || got.GetSoftwareVersion() != sw {
		t.Fatalf("footer calendar/softwareVersion mismatch: %v / %q", got.GetCalendar(), got.GetSoftwareVersion())
	}
	if got.GetStatistics()[0].GetBytesOnDisk() != bytesOnDisk || got.GetStatistics()[0].GetCollectionStatistics().GetTotalChildren() != totC {
		t.Fatalf("collection/bytesOnDisk stats mismatch")
	}
	if got.GetStatistics()[1].GetTimestampStatistics().GetMinimumNanos() != minNanos ||
		got.GetStatistics()[1].GetTimestampStatistics().GetMaximumNanos() != maxNanos {
		t.Fatalf("timestamp nanos stats mismatch")
	}

	// Verify Reader.createSchema handles TIMESTAMP_INSTANT.
	r := &Reader{}
	td, err := r.createSchema(got.GetTypes(), 0)
	if err != nil {
		t.Fatalf("createSchema with TIMESTAMP_INSTANT failed: %v", err)
	}
	field, err := td.GetField("ts_inst")
	if err != nil || field.category != CategoryTimestamp {
		t.Fatalf("ts_inst field = (%v, %v), want CategoryTimestamp", field, err)
	}
}
