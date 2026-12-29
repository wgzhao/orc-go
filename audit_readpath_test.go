package orc

import (
	"bytes"
	"math/big"
	"reflect"
	"testing"
	"time"
)

func TestTreeReaderValueIdempotentAndNextConsumes(t *testing.T) {
	schema, err := ParseSchema(
		"struct<i:bigint,f:float,d:double,sd:string,sdict:string,bin:binary,ts:timestamp,dt:date,b:tinyint,arr:array<int>,m:map<string,int>,u:uniontype<int,string>,dec:decimal(10,2)>",
	)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	ts0 := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	ts1 := time.Date(2025, 6, 7, 8, 9, 10, 0, time.UTC)
	dt0 := Date{time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)}
	dt1 := Date{time.Date(2025, 6, 7, 0, 0, 0, 0, time.UTC)}
	// Write enough rows so sdict uses dictionary encoding while sd uses direct encoding.
	for row := 0; row < 10; row++ {
		ts := ts0
		dt := dt0
		if row%2 == 1 {
			ts = ts1
			dt = dt1
		}
		if err := w.Write(
			int64(row),
			float32(row)+0.5,
			float64(row)+0.25,
			"direct-"+string(rune('a'+row)),
			"dict-const",
			[]byte{byte(row), byte(row + 1)},
			ts,
			dt,
			int8(-row),
			[]int32{int32(row), int32(row + 1)},
			map[string]int32{"k": int32(row)},
			UnionValue{Tag: row % 2, Value: func() interface{} {
				if row%2 == 0 {
					return int32(row)
				}
				return "u"
			}()},
			Decimal{Int: big.NewInt(int64(row * 100)), Scale: 2},
		); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	c := r.Select(schema.Columns()...)
	if !c.Stripes() {
		t.Fatalf("Stripes failed: %v", c.Err())
	}
	for row := 0; row < 10; row++ {
		for colIdx, tr := range c.readers {
			if !tr.Next() {
				t.Fatalf("row %d col %d: Next() = false, err=%v", row, colIdx, tr.Err())
			}
			v1 := tr.Value()
			v2 := tr.Value()
			if !reflect.DeepEqual(v1, v2) {
				t.Fatalf("row %d col %d: Value() not idempotent: first=%#v second=%#v", row, colIdx, v1, v2)
			}
		}
	}
}

func TestFloatTreeReaderTruncatedAndErrorStopsNext(t *testing.T) {
	// Only 3 bytes for a 4-byte float: Next() must return false and record an error.
	fr, err := NewFloatTreeReader(4, nil, bytes.NewReader([]byte{0x01, 0x02, 0x03}), nil)
	if err != nil {
		t.Fatal(err)
	}
	if fr.Next() {
		t.Fatal("expected Next() = false on truncated float stream")
	}
	if fr.Err() == nil {
		t.Fatal("expected non-nil Err() on truncated float stream")
	}
	if fr.Next() {
		t.Fatal("expected subsequent Next() = false after error")
	}
}

func TestCursorScanFastPathAndReuse(t *testing.T) {
	schema, err := ParseSchema("struct<i:bigint,s:string,b:boolean,f:float,d:double,by:tinyint,bin:binary,ts:timestamp,dt:date,dec:decimal(10,2)>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Date(2025, 3, 4, 5, 6, 7, 0, time.UTC)
	dt := Date{time.Date(2025, 3, 4, 0, 0, 0, 0, time.UTC)}
	dec := Decimal{Int: big.NewInt(12345), Scale: 2}
	if err := w.Write(int64(7), "hello", true, float32(1.5), float64(2.5), int8(-9), []byte("abc"), ts, dt, dec); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	c := r.Select(schema.Columns()...)
	if !c.Stripes() {
		t.Fatalf("Stripes failed: %v", c.Err())
	}

	var (
		gi   int64
		gs   string
		gb   bool
		gf   Float
		gd   Double
		gby  int8
		gbin []byte
		gts  time.Time
		gdt  Date
		gdec Decimal
	)
	if !c.Next() {
		t.Fatalf("row 0 Next() failed: %v", c.Err())
	}
	firstRowPtr := &c.Row()[0]
	if err := c.Scan(&gi, &gs, &gb, &gf, &gd, &gby, &gbin, &gts, &gdt, &gdec); err != nil {
		t.Fatalf("row 0 Scan failed: %v", err)
	}
	if gi != 7 || gs != "hello" || !gb || gf != 1.5 || gd != 2.5 || gby != -9 || string(gbin) != "abc" || !gts.Equal(ts) || !gdt.Equal(dt.Time) || gdec.String() != "123.45" {
		t.Fatalf("unexpected row 0 values: %v %q %v %v %v %v %q %v %v %v", gi, gs, gb, gf, gd, gby, gbin, gts, gdt, gdec)
	}

	// Nil pointer destination must return an error.
	var nilInt *int64
	if err := c.Scan(nilInt, &gs, &gb, &gf, &gd, &gby, &gbin, &gts, &gdt, &gdec); err == nil {
		t.Fatal("expected error for nil pointer destination in Scan")
	}

	// Row 1 (all nulls) must zero all destinations and reuse the Row() slice backing array.
	if !c.Next() {
		t.Fatalf("row 1 Next() failed: %v", c.Err())
	}
	if &c.Row()[0] != firstRowPtr {
		t.Fatal("expected Cursor.Row() to reuse backing slice across Next() calls")
	}
	if err := c.Scan(&gi, &gs, &gb, &gf, &gd, &gby, &gbin, &gts, &gdt, &gdec); err != nil {
		t.Fatalf("row 1 Scan failed: %v", err)
	}
	if gi != 0 || gs != "" || gb || gf != 0 || gd != 0 || gby != 0 || gbin != nil || !gts.IsZero() || !gdt.IsZero() || gdec.Int != nil {
		t.Fatalf("expected all destinations zeroed on null row, got: %v %q %v %v %v %v %v %v %v %v", gi, gs, gb, gf, gd, gby, gbin, gts, gdt, gdec)
	}
}

func TestStringTreeWriterCharVarcharMaxLength(t *testing.T) {
	schema, err := ParseSchema("struct<c:char(5),v:varchar(5)>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}

	// 5 Unicode runes (multi-byte UTF-8) must succeed.
	if err := w.Write("你好世界!", "abcde"); err != nil {
		t.Fatalf("expected 5-rune UTF-8 string to succeed: %v", err)
	}
	// 6 runes must be rejected without polluting writer state.
	if err := w.Write("123456", "ok"); err == nil {
		t.Fatal("expected error for char(5) value exceeding maxLength")
	}
	if err := w.Write("ok", "你好世界!!"); err == nil {
		t.Fatal("expected error for varchar(5) value exceeding maxLength")
	}

	// WriteBatch must also reject exceeding maxLength upfront (both Strings and StrBytes+StrOffsets).
	if err := w.WriteBatch(1, []ColumnData{
		{Strings: []string{"123456"}},
		{Strings: []string{"ok"}},
	}); err == nil {
		t.Fatal("expected WriteBatch error for Strings exceeding char(5)")
	}
	if err := w.WriteBatch(1, []ColumnData{
		{StrBytes: []byte("ok"), StrOffsets: []int32{0, 2}},
		{StrBytes: []byte("123456"), StrOffsets: []int32{0, 6}},
	}); err == nil {
		t.Fatal("expected WriteBatch error for StrBytes exceeding varchar(5)")
	}

	// Direct WriteString must also enforce maxLength.
	sw, err := NewStringTreeWriter(CategoryVarchar, CompressionNone{})
	if err != nil {
		t.Fatal(err)
	}
	sw.maxLength = 5
	if err := sw.WriteString("123456"); err == nil {
		t.Fatal("expected direct WriteString to reject string exceeding maxLength")
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if r.NumRows() != 1 {
		t.Fatalf("NumRows = %d, want 1", r.NumRows())
	}
}

func BenchmarkReadPathScan(b *testing.B) {
	schema, err := ParseSchema("struct<id:bigint,f:double,s:string,bin:binary>")
	if err != nil {
		b.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		b.Fatal(err)
	}
	const numRows = 5000
	for i := 0; i < numRows; i++ {
		if err := w.Write(int64(i), float64(i)*1.25, "row-payload-string-value", []byte("0123456789abcdef")); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	raw := buf.Bytes()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := NewReader(bytes.NewReader(raw))
		if err != nil {
			b.Fatal(err)
		}
		c := r.Select("id", "f", "s", "bin")
		var (
			id  int64
			f   Double
			s   string
			bin []byte
		)
		for c.Stripes() {
			for c.Next() {
				if err := c.Scan(&id, &f, &s, &bin); err != nil {
					b.Fatal(err)
				}
			}
		}
		if err := c.Err(); err != nil {
			b.Fatal(err)
		}
	}
}
