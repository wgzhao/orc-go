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

	// Verify Reader.createSchema preserves TIMESTAMP_INSTANT.
	r := &Reader{}
	td, err := r.createSchema(got.GetTypes(), 0)
	if err != nil {
		t.Fatalf("createSchema with TIMESTAMP_INSTANT failed: %v", err)
	}
	field, err := td.GetField("ts_inst")
	if err != nil || field.category != CategoryTimestampInstant {
		t.Fatalf("ts_inst field = (%v, %v), want CategoryTimestampInstant", field, err)
	}
	if gotTypes := td.Types(); len(gotTypes) != 2 || gotTypes[1].GetKind() != proto.Type_TIMESTAMP_INSTANT {
		t.Fatalf("round-tripped Types()[1] = %v, want TIMESTAMP_INSTANT", gotTypes)
	}
}

func TestStringStatisticsUnboundedMaxAndMerge(t *testing.T) {
	unbounded := strings.Repeat("\U0010FFFF", 300) // 1200 bytes; truncateUpperBound returns ("", false)

	// Repro via Add: smaller string after unbounded max must not overwrite Maximum.
	s := NewStringStatistics()
	s.Add(unbounded)
	s.Add("b")
	if s.StringStatistics.Maximum != nil || s.StringStatistics.UpperBound != nil {
		t.Fatalf("Add: expected nil Maximum/UpperBound after unbounded max, got max=%v upper=%v",
			s.StringStatistics.Maximum, s.StringStatistics.UpperBound)
	}
	if s.StringStatistics.GetMinimum() != "b" {
		t.Fatalf("Add: Minimum = %q, want %q", s.StringStatistics.GetMinimum(), "b")
	}

	// Repro via AddBytes: same invariant.
	sb := NewStringStatistics()
	sb.AddBytes([]byte(unbounded))
	sb.AddBytes([]byte("b"))
	if sb.StringStatistics.Maximum != nil || sb.StringStatistics.UpperBound != nil {
		t.Fatalf("AddBytes: expected nil Maximum/UpperBound after unbounded max, got max=%v upper=%v",
			sb.StringStatistics.Maximum, sb.StringStatistics.UpperBound)
	}
	if sb.StringStatistics.GetMinimum() != "b" {
		t.Fatalf("AddBytes: Minimum = %q, want %q", sb.StringStatistics.GetMinimum(), "b")
	}

	// Multi-byte UTF-8 boundary split at byte 1024 (1023 ASCII + 3-byte rune).
	boundary := strings.Repeat("a", 1023) + "中"
	sm := NewStringStatistics()
	sm.Add(boundary)
	if sm.StringStatistics.LowerBound == nil || len(*sm.StringStatistics.LowerBound) > maxStringStatLength || !utf8.ValidString(*sm.StringStatistics.LowerBound) {
		t.Fatalf("invalid UTF-8 LowerBound: %v", sm.StringStatistics.LowerBound)
	}
	if sm.StringStatistics.UpperBound == nil || len(*sm.StringStatistics.UpperBound) > maxStringStatLength || !utf8.ValidString(*sm.StringStatistics.UpperBound) {
		t.Fatalf("invalid UTF-8 UpperBound: %v", sm.StringStatistics.UpperBound)
	}
	if *sm.StringStatistics.LowerBound > boundary || *sm.StringStatistics.UpperBound <= boundary {
		t.Fatalf("UTF-8 boundary bounds out of order")
	}

	// Merge: bounded stripe + unbounded stripe must produce unbounded max (both orders).
	bounded := NewStringStatistics()
	bounded.Add("hello")
	unboundedOnly := NewStringStatistics()
	unboundedOnly.Add(unbounded)

	bounded.Merge(unboundedOnly)
	if bounded.StringStatistics.Maximum != nil || bounded.StringStatistics.UpperBound != nil {
		t.Fatalf("Merge(bounded, unbounded) kept max=%v upper=%v, want nil",
			bounded.StringStatistics.Maximum, bounded.StringStatistics.UpperBound)
	}

	unboundedFirst := NewStringStatistics()
	unboundedFirst.Add(unbounded)
	boundedSecond := NewStringStatistics()
	boundedSecond.Add("z")
	unboundedFirst.Merge(boundedSecond)
	if unboundedFirst.StringStatistics.Maximum != nil || unboundedFirst.StringStatistics.UpperBound != nil {
		t.Fatalf("Merge(unbounded, bounded) overwrote max=%v upper=%v, want nil",
			unboundedFirst.StringStatistics.Maximum, unboundedFirst.StringStatistics.UpperBound)
	}
}

func TestTimestampInstantIgnoresWriterTimezone(t *testing.T) {
	schema, err := ParseSchema("struct<ts_local:timestamp,ts_inst:timestamp_instant>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	wantUTC := time.Date(2026, 6, 15, 12, 0, 0, 123000000, time.UTC)
	if err := w.Write(wantUTC, wantUTC); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Rewrite StripeFooter.writerTimezone to a non-UTC timezone ("America/New_York").
	raw := buf.Bytes()
	origReader, err := NewReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	sf, err := origReader.StripeFooter(0)
	if err != nil {
		t.Fatal(err)
	}
	sf.WriterTimezone = gproto.String("America/New_York")
	newSFBytes, err := gproto.Marshal(sf)
	if err != nil {
		t.Fatal(err)
	}

	stripeInfo := gproto.Clone(origReader.Footer().GetStripes()[0]).(*proto.StripeInformation)
	stripeDataEnd := int(stripeInfo.GetOffset() + stripeInfo.GetIndexLength() + stripeInfo.GetDataLength())
	newSFLen := uint64(len(newSFBytes))
	stripeInfo.FooterLength = &newSFLen

	newFooter := gproto.Clone(origReader.Footer()).(*proto.Footer)
	newFooter.Stripes = []*proto.StripeInformation{stripeInfo}
	newFooterBytes, err := gproto.Marshal(newFooter)
	if err != nil {
		t.Fatal(err)
	}
	newMetaBytes, err := gproto.Marshal(origReader.Metadata())
	if err != nil {
		t.Fatal(err)
	}
	newPS := gproto.Clone(origReader.PostScript()).(*proto.PostScript)
	fl := uint64(len(newFooterBytes))
	ml := uint64(len(newMetaBytes))
	newPS.FooterLength = &fl
	newPS.MetadataLength = &ml
	newPSBytes, err := gproto.Marshal(newPS)
	if err != nil {
		t.Fatal(err)
	}

	var patched bytes.Buffer
	patched.Write(raw[:stripeDataEnd])
	patched.Write(newSFBytes)
	patched.Write(newMetaBytes)
	patched.Write(newFooterBytes)
	patched.Write(newPSBytes)
	patched.WriteByte(byte(len(newPSBytes)))

	r, err := NewReader(bytes.NewReader(patched.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	gotTypes := r.Schema().Types()
	if len(gotTypes) != 3 || gotTypes[1].GetKind() != proto.Type_TIMESTAMP || gotTypes[2].GetKind() != proto.Type_TIMESTAMP_INSTANT {
		t.Fatalf("unexpected schema kinds: %v", gotTypes)
	}

	c := r.Select("ts_local", "ts_inst")
	if !c.Stripes() || !c.Next() {
		t.Fatalf("expected 1 row, err=%v", c.Err())
	}
	row := c.Row()
	gotLocal := row[0].(time.Time)
	gotInstant := row[1].(time.Time)

	if !gotInstant.Equal(wantUTC) {
		t.Fatalf("TIMESTAMP_INSTANT = %v, want exact UTC %v", gotInstant, wantUTC)
	}
	if gotLocal.Equal(wantUTC) {
		t.Fatalf("local TIMESTAMP was not adjusted by America/New_York writerTimezone: got %v", gotLocal)
	}
}

func TestDecimalStatisticsNilMantissaAndAllNullExtendedStats(t *testing.T) {
	ds := NewDecimalStatistics()
	ds.AddDecimal(Decimal{Int: nil, Scale: 2})
	if ds.GetNumberOfValues() != 0 || !ds.GetHasNull() {
		t.Fatalf("nil mantissa should record null: num=%d hasNull=%v", ds.GetNumberOfValues(), ds.GetHasNull())
	}
	ds.AddDecimal(NewDecimal(big.NewInt(1234), 2))
	if ds.GetNumberOfValues() != 1 || !ds.GetHasNull() {
		t.Fatalf("after valid decimal: num=%d hasNull=%v", ds.GetNumberOfValues(), ds.GetHasNull())
	}
	if ds.DecimalStatistics.GetMinimum() != "12.34" || ds.DecimalStatistics.GetMaximum() != "12.34" || ds.DecimalStatistics.GetSum() != "12.34" {
		t.Fatalf("decimal stats after nil mantissa = (%q,%q,%q), want (12.34,12.34,12.34)",
			ds.DecimalStatistics.GetMinimum(), ds.DecimalStatistics.GetMaximum(), ds.DecimalStatistics.GetSum())
	}

	// All-null columns across all extended stat types.
	schema, err := ParseSchema("struct<f:float,d:double,dt:date,dec:decimal(10,2),bin:binary,ts:timestamp,s:string>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(nil, nil, nil, nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	for col := 1; col <= 7; col++ {
		st := r.Footer().GetStatistics()[col]
		if st.GetNumberOfValues() != 0 || !st.GetHasNull() {
			t.Fatalf("col %d all-null stats: num=%d hasNull=%v", col, st.GetNumberOfValues(), st.GetHasNull())
		}
	}
}

func TestCompressionZlibDecoderCloseOnErrorsAndAbandon(t *testing.T) {
	// 1. Corrupt/truncated header closes flateReader.
	var encoded bytes.Buffer
	enc := (CompressionZlib{Level: -1}).Encoder(&encoded)
	payload := bytes.Repeat([]byte("hello world zlib "), 64)
	if _, err := enc.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}

	// Valid chunk followed by a truncated 2-byte header.
	withTruncHeader := append(append([]byte(nil), encoded.Bytes()...), 0x04, 0x00)
	dec := (CompressionZlib{}).Decoder(bytes.NewReader(withTruncHeader)).(*CompressionZlibDecoder)
	buf := make([]byte, len(payload)+16)
	if _, err := dec.Read(buf[:16]); err != nil {
		t.Fatalf("first read failed: %v", err)
	}
	if dec.flateReader == nil {
		t.Fatal("expected flateReader to be allocated during active read")
	}
	for {
		_, err := dec.Read(buf)
		if err != nil {
			break
		}
	}
	if dec.flateReader != nil {
		t.Fatal("expected flateReader to be closed on truncated-header error")
	}

	// 2. Corrupt deflate payload closes flateReader.
	hdr, err := compressionHeader(4, false)
	if err != nil {
		t.Fatal(err)
	}
	corruptStream := append(hdr, 0xff, 0xff, 0xff, 0xff)
	dec2 := (CompressionZlib{}).Decoder(bytes.NewReader(corruptStream)).(*CompressionZlibDecoder)
	if _, err := dec2.Read(buf); err == nil {
		t.Fatal("expected error reading corrupt deflate payload")
	}
	if dec2.flateReader != nil {
		t.Fatal("expected flateReader to be closed on deflate error")
	}

	// 3. Partial read abandonment via explicit Close().
	dec3 := (CompressionZlib{}).Decoder(bytes.NewReader(encoded.Bytes())).(*CompressionZlibDecoder)
	if _, err := dec3.Read(buf[:8]); err != nil {
		t.Fatalf("partial read failed: %v", err)
	}
	if dec3.flateReader == nil {
		t.Fatal("expected flateReader to be non-nil before Close")
	}
	if err := dec3.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if dec3.flateReader != nil || dec3.decoded != nil {
		t.Fatal("expected Close to clear flateReader and decoded")
	}
}

func TestDoubleStatisticsEndToEndNaNAndInf(t *testing.T) {
	schema, err := ParseSchema("struct<d:double>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	// Stripe 0 via Write.
	if err := w.Write(math.NaN()); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(math.Inf(1)); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(1.5); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	// Stripe 1 via WriteBatch.
	if err := w.WriteBatch(3, []ColumnData{
		{Floats: []float64{math.Inf(-1), -2.5, math.NaN()}},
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
	colStat := r.Footer().GetStatistics()[1]
	ds := colStat.GetDoubleStatistics()
	if ds == nil {
		t.Fatal("expected DoubleStatistics")
	}
	if colStat.GetNumberOfValues() != 6 || colStat.GetHasNull() {
		t.Fatalf("base stats = (num=%d, hasNull=%v), want (6, false)", colStat.GetNumberOfValues(), colStat.GetHasNull())
	}
	if !math.IsInf(ds.GetMinimum(), -1) || !math.IsInf(ds.GetMaximum(), 1) {
		t.Fatalf("min/max = (%v,%v), want (-Inf,+Inf)", ds.GetMinimum(), ds.GetMaximum())
	}
	if ds.Sum != nil {
		t.Fatalf("expected nil Sum with NaN/Inf, got %v", *ds.Sum)
	}
}
