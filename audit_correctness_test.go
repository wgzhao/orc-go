package orc

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"math/big"
	"math/rand"
	"reflect"
	"testing"

	"github.com/klauspost/compress/flate"

	"github.com/wgzhao/orc-go/proto"
)

func TestCompressionZlibMultiChunkOver8MiB(t *testing.T) {
	// > 8 MiB of incompressible data would previously exceed the 23-bit ORC chunk
	// header limit and silently drop the header in CompressionZlibEncoder.Close.
	const payloadSize = (1 << 23) + 64*1024
	rng := rand.New(rand.NewSource(1337))
	payload := make([]byte, payloadSize)
	if _, err := rng.Read(payload); err != nil {
		t.Fatal(err)
	}

	codec := CompressionZlib{}
	var encoded bytes.Buffer
	enc := codec.Encoder(&encoded)
	if _, err := enc.Write(payload); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	if err := enc.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Verify chunk framing respects DefaultCompressionChunkSize.
	r := bytes.NewReader(encoded.Bytes())
	chunks := 0
	for r.Len() > 0 {
		chunkLen, _, err := readCompressionHeader(r)
		if err != nil {
			t.Fatalf("chunk %d header error: %v", chunks, err)
		}
		if chunkLen > int(DefaultCompressionChunkSize) {
			t.Fatalf("chunk %d length %d exceeds DefaultCompressionChunkSize %d", chunks, chunkLen, DefaultCompressionChunkSize)
		}
		if _, err := io.CopyN(io.Discard, r, int64(chunkLen)); err != nil {
			t.Fatalf("chunk %d payload error: %v", chunks, err)
		}
		chunks++
	}
	if chunks <= 1 {
		t.Fatalf("expected multiple chunks for %d-byte payload, got %d", payloadSize, chunks)
	}

	decoded, err := io.ReadAll(codec.Decoder(bytes.NewReader(encoded.Bytes())))
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}
	if !bytes.Equal(decoded, payload) {
		t.Fatalf("decoded payload mismatch: got %d bytes, want %d bytes", len(decoded), len(payload))
	}
}

func TestCompressionZlibEncoderCompat(t *testing.T) {
	// Zero-value encoder must not panic on Write/Flush/Close.
	var zero CompressionZlibEncoder
	if err := zero.Flush(); err != nil {
		t.Fatalf("zero-value Flush() error: %v", err)
	}
	if err := zero.Close(); err != nil {
		t.Fatalf("zero-value Close() error: %v", err)
	}
	if _, err := zero.Write([]byte("hello")); err == nil {
		t.Fatal("expected zero-value Write() to return an error, got nil")
	}

	// Exported Level field must remain accessible and respected.
	var encoded bytes.Buffer
	enc := CompressionZlib{Level: flate.BestSpeed}.Encoder(&encoded)
	zenc, ok := enc.(*CompressionZlibEncoder)
	if !ok {
		t.Fatalf("expected *CompressionZlibEncoder, got %T", enc)
	}
	if zenc.Level != flate.BestSpeed {
		t.Fatalf("Level = %d, want %d", zenc.Level, flate.BestSpeed)
	}
	payload := bytes.Repeat([]byte("orc-zlib-compat-"), 1024)
	if _, err := zenc.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := zenc.Close(); err != nil {
		t.Fatal(err)
	}
	decoded, err := io.ReadAll(CompressionZlib{}.Decoder(bytes.NewReader(encoded.Bytes())))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, payload) {
		t.Fatal("decoded payload mismatch")
	}
}

func TestCustomBlockSizeSyncedToPostScript(t *testing.T) {
	const customBlockSize = 64 * 1024
	const numRows = 400
	schema, err := ParseSchema("struct<id:int,val:binary>")
	if err != nil {
		t.Fatal(err)
	}

	rng := rand.New(rand.NewSource(42))
	blobs := make([][]byte, numRows)
	for i := range blobs {
		// 512 bytes * 400 rows = 200 KiB of incompressible data (> 3 * customBlockSize),
		// ensuring BufferedWriter spills multiple chunks at customBlockSize rather than 256 KiB.
		b := make([]byte, 512)
		if _, err := rng.Read(b); err != nil {
			t.Fatal(err)
		}
		blobs[i] = b
	}

	for _, tc := range []struct {
		name  string
		codec CompressionCodec
	}{
		{name: "Zlib", codec: CompressionZlib{BlockSize: customBlockSize}},
		{name: "Snappy", codec: CompressionSnappy{BlockSize: customBlockSize}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			w, err := NewWriter(&buf, SetSchema(schema), SetCompression(tc.codec))
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < numRows; i++ {
				if err := w.Write(int32(i), blobs[i]); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			rawFile := buf.Bytes()
			r, err := NewReader(bytes.NewReader(rawFile))
			if err != nil {
				t.Fatal(err)
			}
			if got := r.postScript.GetCompressionBlockSize(); got != customBlockSize {
				t.Fatalf("PostScript.CompressionBlockSize = %d, want %d", got, customBlockSize)
			}

			// Verify BufferedWriter actually framed the val DATA stream into multiple chunks <= customBlockSize.
			sf, err := r.StripeFooter(0)
			if err != nil {
				t.Fatal(err)
			}
			stripe := r.Footer().Stripes[0]
			offset := stripe.GetOffset()
			valDataChunks := 0
			for _, st := range sf.GetStreams() {
				length := st.GetLength()
				if st.GetColumn() == 2 && st.GetKind() == proto.Stream_DATA {
					sr := bytes.NewReader(rawFile[offset : offset+length])
					for sr.Len() > 0 {
						chunkLen, _, err := readCompressionHeader(sr)
						if err != nil {
							t.Fatalf("chunk header error: %v", err)
						}
						if chunkLen > customBlockSize {
							t.Fatalf("chunk length %d exceeds customBlockSize %d", chunkLen, customBlockSize)
						}
						if _, err := io.CopyN(io.Discard, sr, int64(chunkLen)); err != nil {
							t.Fatalf("chunk payload error: %v", err)
						}
						valDataChunks++
					}
				}
				offset += length
			}
			if valDataChunks < 3 {
				t.Fatalf("expected >= 3 chunks of <= %d bytes for ~200 KiB payload, got %d", customBlockSize, valDataChunks)
			}

			c := r.Select("id", "val")
			rows := 0
			for c.Stripes() {
				for c.Next() {
					row := c.Row()
					if !bytes.Equal(row[1].([]byte), blobs[rows]) {
						t.Fatalf("row %d payload mismatch", rows)
					}
					rows++
				}
			}
			if err := c.Err(); err != nil {
				t.Fatalf("Cursor error: %v", err)
			}
			if rows != numRows {
				t.Fatalf("read %d rows, want %d", rows, numRows)
			}
		})
	}
}

func TestWriteBatchAtomicValidation(t *testing.T) {
	schema, err := ParseSchema("struct<a:bigint,b:string>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}

	// Column 0 is valid (Ints), column 1 has mismatched slice length -> must fail
	// without mutating column 0 or root row count.
	err = w.WriteBatch(3, []ColumnData{
		{Ints: []int64{1, 2, 3}},
		{Strings: []string{"only-one"}},
	})
	if err == nil {
		t.Fatal("expected error for mismatched column batch length, got nil")
	}

	// Subsequent valid batch must write cleanly with no stream misalignment.
	if err := w.WriteBatch(2, []ColumnData{
		{Ints: []int64{10, 20}},
		{Strings: []string{"x", "y"}},
	}); err != nil {
		t.Fatalf("valid WriteBatch after failed batch failed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if r.NumRows() != 2 {
		t.Fatalf("NumRows = %d, want 2", r.NumRows())
	}
	c := r.Select("a", "b")
	var gotA []int64
	var gotB []string
	for c.Stripes() {
		for c.Next() {
			row := c.Row()
			gotA = append(gotA, row[0].(int64))
			gotB = append(gotB, row[1].(string))
		}
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if len(gotA) != 2 || gotA[0] != 10 || gotA[1] != 20 || gotB[0] != "x" || gotB[1] != "y" {
		t.Fatalf("unexpected rows: a=%v b=%v", gotA, gotB)
	}
}

func TestParseSchemaArrayMapParentAndSyntax(t *testing.T) {
	schema, err := ParseSchema("struct<a:array<int>,m:map<string,bigint>>")
	if err != nil {
		t.Fatal(err)
	}
	arrCol, err := schema.GetField("a")
	if err != nil {
		t.Fatal(err)
	}
	if len(arrCol.children) != 1 || arrCol.children[0].parent != arrCol {
		t.Fatalf("array child parent not set properly: %+v", arrCol.children)
	}
	mapCol, err := schema.GetField("m")
	if err != nil {
		t.Fatal(err)
	}
	if len(mapCol.children) != 2 || mapCol.children[0].parent != mapCol || mapCol.children[1].parent != mapCol {
		t.Fatalf("map children parent not set properly: %+v", mapCol.children)
	}

	// Reject malformed field name containing comma.
	if _, err := ParseSchema("struct<a,b:int>"); err == nil {
		t.Fatal("expected ParseSchema to reject comma in field name")
	}

	// Multi-level GetField on a non-struct field must return an error, not panic.
	if _, err := schema.GetField("a.nested"); err == nil {
		t.Fatal("expected error for multi-level GetField on array column")
	}
	// Reject malformed dotted paths with empty segments.
	for _, bad := range []string{"a.", ".a", "a..nested"} {
		if _, err := schema.GetField(bad); err == nil {
			t.Fatalf("expected error for malformed field path %q", bad)
		}
	}

	// ToJSON must produce valid JSON even with quotes, backslashes, and control characters.
	tricky, err := NewTypeDescription(
		SetCategory(CategoryStruct),
		AddField("col\"with\\quote\x00\a\v", SetCategory(CategoryInt)),
	)
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]interface{}
	if err := json.Unmarshal([]byte(tricky.ToJSON()), &parsed); err != nil {
		t.Fatalf("ToJSON produced invalid JSON: %v (raw: %s)", err, tricky.ToJSON())
	}
}

func TestDecimalZeroAndNegativeScaleSafe(t *testing.T) {
	cases := []Decimal{
		{},
		{Int: nil, Scale: 2},
		{Int: big.NewInt(123), Scale: -2},
		{Int: big.NewInt(-45), Scale: -3},
	}
	for _, d := range cases {
		_ = d.String()
		_ = d.Float64()
		_ = d.Float32()
		if _, err := d.MarshalJSON(); err != nil {
			t.Fatalf("MarshalJSON(%+v) returned error: %v", d, err)
		}
	}

	if got := (Decimal{Int: big.NewInt(123), Scale: -2}).String(); got != "12300" {
		t.Fatalf("negative scale String() = %q, want %q", got, "12300")
	}
	if got := (Decimal{Int: big.NewInt(123), Scale: -2}).Float64(); got != 12300 {
		t.Fatalf("negative scale Float64() = %v, want 12300", got)
	}
}

func TestWriterCloseNoEmptyStripeAfterFlush(t *testing.T) {
	schema, err := ParseSchema("struct<id:int>")
	if err != nil {
		t.Fatal(err)
	}

	t.Run("flush_then_close", func(t *testing.T) {
		var buf bytes.Buffer
		w, err := NewWriter(&buf, SetSchema(schema))
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Write(int32(1)); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		r, err := NewReader(bytes.NewReader(buf.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		if got := len(r.footer.Stripes); got != 1 {
			t.Fatalf("stripe count = %d, want 1", got)
		}
	})

	t.Run("zero_rows_close", func(t *testing.T) {
		var buf bytes.Buffer
		w, err := NewWriter(&buf, SetSchema(schema))
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		r, err := NewReader(bytes.NewReader(buf.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		if got := len(r.footer.Stripes); got != 0 {
			t.Fatalf("stripe count = %d, want 0", got)
		}
		if r.NumRows() != 0 {
			t.Fatalf("NumRows = %d, want 0", r.NumRows())
		}
		if got, want := len(r.footer.GetStatistics()), len(r.footer.GetTypes()); got != want {
			t.Fatalf("footer.Statistics len = %d, want %d (matching schema types)", got, want)
		}
		for i, cs := range r.footer.GetStatistics() {
			if cs.GetNumberOfValues() != 0 || cs.GetHasNull() {
				t.Fatalf("col %d zero-row stats = (num=%d, hasNull=%v), want (0, false)", i, cs.GetNumberOfValues(), cs.GetHasNull())
			}
		}
	})

	t.Run("flush_zero_rows_and_double_flush", func(t *testing.T) {
		var buf bytes.Buffer
		w, err := NewWriter(&buf, SetSchema(schema))
		if err != nil {
			t.Fatal(err)
		}
		// Flush before writing any rows must be a no-op.
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := w.Write(int32(99)); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		// Second consecutive Flush must not write an empty stripe.
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		r, err := NewReader(bytes.NewReader(buf.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		if got := len(r.footer.Stripes); got != 1 {
			t.Fatalf("stripe count = %d, want 1", got)
		}
		if r.NumRows() != 1 {
			t.Fatalf("NumRows = %d, want 1", r.NumRows())
		}
	})
}

func TestCursorSelectErrorNotSwallowed(t *testing.T) {
	schema, err := ParseSchema("struct<id:int>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(int32(42)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	c := r.Select("does_not_exist")
	if c.Err() == nil {
		t.Fatal("expected Select error, got nil")
	}
	if err := c.SelectStripe(0); err == nil {
		t.Fatal("expected SelectStripe(0) to return prior Select error, got nil")
	}
	if c.Stripes() {
		t.Fatal("expected Stripes() to return false when Select failed")
	}
	if c.Err() == nil {
		t.Fatal("expected c.Err() to remain non-nil after SelectStripe/Stripes")
	}

	// Re-selecting a valid column must clear the prior select error and allow reading.
	c.Select("id")
	if c.Err() != nil {
		t.Fatalf("expected Select(\"id\") to clear prior select error, got %v", c.Err())
	}
	if !c.Stripes() || !c.Next() {
		t.Fatalf("expected to read row after re-selecting valid column, err=%v", c.Err())
	}
	if got := c.Row()[0].(int64); got != 42 {
		t.Fatalf("row[0] = %d, want 42", got)
	}
}

func TestIntegerStatisticsSumOverflow(t *testing.T) {
	t.Run("positive_overflow_AddInt64", func(t *testing.T) {
		s := NewIntegerStatistics()
		s.AddInt64(math.MaxInt64)
		s.AddInt64(1)
		if s.IntStatistics.Sum != nil {
			t.Fatalf("expected Sum to be nil on overflow, got %d", *s.IntStatistics.Sum)
		}
		if s.IntStatistics.GetMaximum() != math.MaxInt64 || s.IntStatistics.GetMinimum() != 1 {
			t.Fatalf("unexpected min/max: min=%d max=%d", s.IntStatistics.GetMinimum(), s.IntStatistics.GetMaximum())
		}
		// Further additions must keep Sum nil.
		s.AddInt64(-100)
		if s.IntStatistics.Sum != nil {
			t.Fatalf("expected Sum to stay nil after overflow, got %d", *s.IntStatistics.Sum)
		}
	})

	t.Run("negative_overflow_Add", func(t *testing.T) {
		s := NewIntegerStatistics()
		s.Add(int64(math.MinInt64))
		s.Add(int64(-1))
		if s.IntStatistics.Sum != nil {
			t.Fatalf("expected Sum to be nil on negative overflow, got %d", *s.IntStatistics.Sum)
		}
	})

	t.Run("overflow_on_Merge", func(t *testing.T) {
		a := NewIntegerStatistics()
		a.AddInt64(math.MaxInt64 - 5)
		b := NewIntegerStatistics()
		b.AddInt64(10)
		a.Merge(b)
		if a.IntStatistics.Sum != nil {
			t.Fatalf("expected merged Sum to be nil on overflow, got %d", *a.IntStatistics.Sum)
		}

		// Merging an already-overflowed stats into a normal stats must propagate nil Sum.
		c := NewIntegerStatistics()
		c.AddInt64(1)
		c.Merge(a)
		if c.IntStatistics.Sum != nil {
			t.Fatalf("expected propagated Sum to be nil, got %d", *c.IntStatistics.Sum)
		}

		// Merging an empty stats with Sum == nil and NumberOfValues == 0 must NOT poison existing Sum.
		d := NewIntegerStatistics()
		d.AddInt64(42)
		empty := NewIntegerStatistics()
		empty.IntStatistics.Sum = nil
		d.Merge(empty)
		d.Merge(&IntegerStatistics{})
		if d.IntStatistics.Sum == nil || *d.IntStatistics.Sum != 42 {
			t.Fatalf("merging empty stats poisoned Sum: got %v, want 42", d.IntStatistics.Sum)
		}

		// Merging a stats with nil IntStatistics but NumberOfValues > 0 must invalidate Sum.
		numVals := uint64(3)
		hasNull := false
		missingIntStats := &IntegerStatistics{
			BaseStatistics: BaseStatistics{
				ColumnStatistics: &proto.ColumnStatistics{
					NumberOfValues: &numVals,
					HasNull:        &hasNull,
				},
			},
		}
		d.Merge(missingIntStats)
		if d.IntStatistics.Sum != nil {
			t.Fatalf("expected Sum to be nil after merging non-empty stats without IntStatistics, got %d", *d.IntStatistics.Sum)
		}

		// Zero-value receiver must not panic on Merge.
		(&IntegerStatistics{}).Merge(c)
	})

	t.Run("deserialized_overflow_no_resurrection", func(t *testing.T) {
		makeDeserializedOverflow := func() *IntegerStatistics {
			numVals := uint64(2)
			hasNull := false
			minVal := int64(10)
			maxVal := int64(math.MaxInt64)
			return &IntegerStatistics{
				BaseStatistics: BaseStatistics{
					ColumnStatistics: &proto.ColumnStatistics{
						NumberOfValues: &numVals,
						HasNull:        &hasNull,
						IntStatistics: &proto.IntegerStatistics{
							Minimum: &minVal,
							Maximum: &maxVal,
							Sum:     nil,
						},
					},
				},
			}
		}

		s1 := makeDeserializedOverflow()
		s1.AddInt64(50)
		if s1.IntStatistics.Sum != nil {
			t.Fatalf("AddInt64 resurrected Sum on deserialized overflowed stats: got %d", *s1.IntStatistics.Sum)
		}
		if s1.IntStatistics.GetMinimum() != 10 {
			t.Fatalf("AddInt64 overwrote deserialized Minimum: got %d, want 10", s1.IntStatistics.GetMinimum())
		}

		s2 := makeDeserializedOverflow()
		normal := NewIntegerStatistics()
		normal.AddInt64(50)
		s2.Merge(normal)
		if s2.IntStatistics.Sum != nil {
			t.Fatalf("Merge resurrected Sum on deserialized overflowed stats: got %d", *s2.IntStatistics.Sum)
		}
		if s2.IntStatistics.GetMinimum() != 10 {
			t.Fatalf("Merge overwrote deserialized Minimum: got %d, want 10", s2.IntStatistics.GetMinimum())
		}

		s3 := makeDeserializedOverflow()
		s3.Add(int64(50))
		if s3.IntStatistics.Sum != nil {
			t.Fatalf("Add resurrected Sum on deserialized overflowed stats: got %d", *s3.IntStatistics.Sum)
		}
		if s3.IntStatistics.GetMinimum() != 10 {
			t.Fatalf("Add overwrote deserialized Minimum: got %d, want 10", s3.IntStatistics.GetMinimum())
		}
	})
}

func TestFloatAndIntegerTreeWriterValidation(t *testing.T) {
	fw, err := NewFloatTreeWriter(CategoryDouble, CompressionNone{}, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := fw.Write("not-a-float"); err == nil {
		t.Fatal("expected error writing string to double column")
	}
	if got := fw.Statistics().Statistics().GetNumberOfValues(); got != 0 {
		t.Fatalf("NumberOfValues polluted after failed Write: got %d, want 0", got)
	}

	sw, err := NewIntegerTreeWriter(CategoryShort, CompressionNone{})
	if err != nil {
		t.Fatal(err)
	}
	if err := sw.Write(int8(12)); err != nil {
		t.Fatalf("expected smallint to accept int8: %v", err)
	}
	if err := sw.Write(int16(32000)); err != nil {
		t.Fatalf("expected smallint to accept int16: %v", err)
	}
	if err := sw.Write(int32(40000)); err == nil {
		t.Fatal("expected smallint to reject out-of-range int32")
	}
	if got := sw.Statistics().Statistics().GetNumberOfValues(); got != 2 {
		t.Fatalf("NumberOfValues = %d, want 2", got)
	}

	// Verify multi-column Writer.Write rejects invalid smallint/double upfront without polluting column 0.
	schema, err := ParseSchema("struct<a:int,b:smallint,c:double>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(int32(10), int32(40000), float64(1.5)); err == nil {
		t.Fatal("expected out-of-range smallint error in Writer.Write")
	}
	if err := w.Write(int32(11), int16(2), "not-a-double"); err == nil {
		t.Fatal("expected invalid double type error in Writer.Write")
	}
	if err := w.Write(int32(20), int16(7), float64(3.5)); err != nil {
		t.Fatalf("valid Writer.Write after rejections failed: %v", err)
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
	c := r.Select("a", "b", "c")
	if !c.Stripes() || !c.Next() {
		t.Fatalf("expected 1 row, err=%v", c.Err())
	}
	row := c.Row()
	gotDouble := 0.0
	switch v := row[2].(type) {
	case float64:
		gotDouble = v
	case Double:
		gotDouble = float64(v)
	default:
		t.Fatalf("row[2] type = %T (%v), want float64 or Double", row[2], row[2])
	}
	if row[0] != int64(20) || row[1] != int64(7) || gotDouble != 3.5 {
		t.Fatalf("unexpected row after failed writes: %v, want [20 7 3.5]", row)
	}
	if c.Next() {
		t.Fatal("expected no extra rows")
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestRunLengthIntegerReaderV2DeltaCorruptZeroLength(t *testing.T) {
	// Header: encoding=3 (Delta, 0b11<<6=0xC0), fb=1 (bit width 2, 0b00001<<1=0x02),
	// length high bit=0, next byte=0 => l=0.
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{name: "with_trailing_bytes", data: []byte{0xC2, 0x00, 0x00, 0x04}},
		{name: "truncated_header_only", data: []byte{0xC2, 0x00}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRunLengthIntegerReaderV2(bytes.NewReader(tc.data), true, false)
			if r.Next() {
				_ = r.Int()
			}
			if !errors.Is(r.Err(), ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt for fb!=0 and l==0 delta stream, got %v", r.Err())
			}
			if r.numLiterals != 0 {
				t.Fatalf("numLiterals polluted to %d on ErrCorrupt, want 0", r.numLiterals)
			}
		})
	}
}

func TestWriteBatchRangeAndComplexValidation(t *testing.T) {
	schema, err := ParseSchema("struct<s:smallint,arr:array<int>,dec:decimal(5,2)>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema))
	if err != nil {
		t.Fatal(err)
	}

	validDec := NewDecimal(big.NewInt(12345), 2)
	invalidDec := NewDecimal(big.NewInt(123456), 2) // 6 digits > precision 5

	// Out-of-range smallint must fail upfront without mutating writer.
	if err := w.WriteBatch(2, []ColumnData{
		{Ints: []int64{10, 40000}},
		{Values: []interface{}{[]int32{1}, []int32{2}}},
		{Decimals: []Decimal{validDec, validDec}},
	}); err == nil {
		t.Fatal("expected out-of-range smallint error in WriteBatch")
	}

	// Invalid element type inside complex array<int> must fail upfront without mutating column 0.
	if err := w.WriteBatch(2, []ColumnData{
		{Ints: []int64{10, 20}},
		{Values: []interface{}{[]int32{1}, []interface{}{int32(2), "bad"}}},
		{Decimals: []Decimal{validDec, validDec}},
	}); err == nil {
		t.Fatal("expected invalid array element type error in WriteBatch")
	}

	// Invalid decimal precision must fail upfront without mutating columns 0..1.
	if err := w.WriteBatch(1, []ColumnData{
		{Ints: []int64{10}},
		{Values: []interface{}{[]int32{1}}},
		{Decimals: []Decimal{invalidDec}},
	}); err == nil {
		t.Fatal("expected invalid decimal precision error in WriteBatch")
	}

	// Valid batch after all rejections must write cleanly and read back aligned values.
	if err := w.WriteBatch(1, []ColumnData{
		{Ints: []int64{7}},
		{Values: []interface{}{[]int32{100, 200}}},
		{Decimals: []Decimal{validDec}},
	}); err != nil {
		t.Fatalf("valid WriteBatch failed: %v", err)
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
	c := r.Select("s", "arr", "dec")
	if !c.Stripes() || !c.Next() {
		t.Fatalf("expected 1 row, err=%v", c.Err())
	}
	row := c.Row()
	if row[0] != int64(7) {
		t.Fatalf("row[0] = %v (%T), want int64(7)", row[0], row[0])
	}
	wantArr := []interface{}{int64(100), int64(200)}
	if !reflect.DeepEqual(row[1], wantArr) {
		t.Fatalf("row[1] = %#v, want %#v", row[1], wantArr)
	}
	gotDec, ok := row[2].(Decimal)
	if !ok || gotDec.String() != "123.45" {
		t.Fatalf("row[2] = %v (%T), want Decimal(123.45)", row[2], row[2])
	}
	if c.Next() {
		t.Fatal("expected no extra rows")
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
}
