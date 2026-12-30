package orc

import (
	"bytes"
	"fmt"
	"io"
	"math/big"
	"testing"
	"time"

	"github.com/wgzhao/orc-go/proto"
)

func TestWriteBatchRoundTrip(t *testing.T) {
	schema, err := ParseSchema("struct<i:bigint,d:double,b:boolean,s:string,bin:binary,dt:date,ts:timestamp,dec:decimal(10,2)>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionSnappy{}))
	if err != nil {
		t.Fatal(err)
	}

	const numRows = 128
	ints := make([]int64, numRows)
	floats := make([]float64, numRows)
	bools := make([]bool, numRows)
	validInt := make([]bool, numRows)
	validStr := make([]bool, numRows)
	strBytes := make([]byte, 0, numRows*16)
	strOffsets := make([]int32, 1, numRows+1)
	binBytes := make([]byte, 0, numRows*8)
	binOffsets := make([]int32, 1, numRows+1)
	times := make([]time.Time, numRows)
	decs := make([]Decimal, numRows)

	baseTime := time.Date(2026, 6, 15, 12, 30, 45, 123000000, time.UTC)
	for i := 0; i < numRows; i++ {
		validInt[i] = i%7 != 0
		validStr[i] = i%5 != 0
		ints[i] = int64(i * 10)
		floats[i] = float64(i) * 1.5
		bools[i] = i%2 == 0
		if validStr[i] {
			strBytes = append(strBytes, fmt.Sprintf("row-%03d", i)...)
		}
		strOffsets = append(strOffsets, int32(len(strBytes)))
		binBytes = append(binBytes, byte(i), byte(i+1))
		binOffsets = append(binOffsets, int32(len(binBytes)))
		times[i] = baseTime.Add(time.Duration(i) * time.Second)
		decs[i] = NewDecimal(big.NewInt(int64(i*100+5)), 2)
	}

	cols := []ColumnData{
		{Valid: validInt, Ints: ints},
		{Floats: floats},
		{Bools: bools},
		{Valid: validStr, StrBytes: strBytes, StrOffsets: strOffsets},
		{StrBytes: binBytes, StrOffsets: binOffsets},
		{Times: times},
		{Times: times},
		{Decimals: decs},
	}

	if err := w.WriteBatch(numRows, cols); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	c := r.Select("i", "d", "b", "s", "bin", "dt", "ts", "dec")
	row := 0
	for c.Stripes() {
		for c.Next() {
			vals := c.Row()
			if validInt[row] {
				if got, ok := vals[0].(int64); !ok || got != ints[row] {
					t.Fatalf("row %d int = %v (%T), want %d", row, vals[0], vals[0], ints[row])
				}
			} else if vals[0] != nil {
				t.Fatalf("row %d int = %v, want nil", row, vals[0])
			}
			switch v := vals[1].(type) {
			case float64:
				if v != floats[row] {
					t.Fatalf("row %d float = %v, want %v", row, v, floats[row])
				}
			case Double:
				if float64(v) != floats[row] {
					t.Fatalf("row %d float = %v, want %v", row, v, floats[row])
				}
			default:
				t.Fatalf("row %d float type = %T (%v), want float64/Double", row, vals[1], vals[1])
			}
			if got, ok := vals[2].(bool); !ok || got != bools[row] {
				t.Fatalf("row %d bool = %v, want %v", row, vals[2], bools[row])
			}
			if validStr[row] {
				want := fmt.Sprintf("row-%03d", row)
				if got, ok := vals[3].(string); !ok || got != want {
					t.Fatalf("row %d string = %v, want %s", row, vals[3], want)
				}
			} else if vals[3] != nil {
				t.Fatalf("row %d string = %v, want nil", row, vals[3])
			}
			row++
		}
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if row != numRows {
		t.Fatalf("got %d rows, want %d", row, numRows)
	}
}

func TestWriteBatchBufferReuseSafety(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cardinality int
		wantEnc     proto.ColumnEncoding_Kind
	}{
		{"dictionary_mode", 4, proto.ColumnEncoding_DICTIONARY_V2},
		{"direct_mode", 3000, proto.ColumnEncoding_DIRECT_V2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema, err := ParseSchema("struct<s:string>")
			if err != nil {
				t.Fatal(err)
			}
			var buf bytes.Buffer
			w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
			if err != nil {
				t.Fatal(err)
			}

			const batchRows = 500
			const totalBatches = 6
			var raw []byte
			offs := make([]int32, 0, batchRows+1)

			for b := 0; b < totalBatches; b++ {
				raw = raw[:0]
				offs = append(offs[:0], 0)
				for i := 0; i < batchRows; i++ {
					idx := b*batchRows + i
					raw = append(raw, fmt.Sprintf("val-%06d", idx%tc.cardinality)...)
					offs = append(offs, int32(len(raw)))
				}
				if err := w.WriteBatch(batchRows, []ColumnData{{StrBytes: raw, StrOffsets: offs}}); err != nil {
					t.Fatal(err)
				}
				// Clobber caller buffer immediately after WriteBatch returns.
				for i := range raw {
					raw[i] = 'X'
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())})
			if err != nil {
				t.Fatal(err)
			}
			stripe, err := r.getStripe(0, 0, 1)
			if err != nil {
				t.Fatal(err)
			}
			enc, err := stripe.getColumn(1)
			if err != nil {
				t.Fatal(err)
			}
			if enc.GetKind() != tc.wantEnc {
				t.Fatalf("encoding = %s, want %s", enc.GetKind(), tc.wantEnc)
			}
			c := r.Select("s")
			idx := 0
			for c.Stripes() {
				for c.Next() {
					want := fmt.Sprintf("val-%06d", idx%tc.cardinality)
					if got := c.Row()[0]; got != want {
						t.Fatalf("row %d = %q, want %q", idx, got, want)
					}
					idx++
				}
			}
			if err := c.Err(); err != nil {
				t.Fatal(err)
			}
			if idx != batchRows*totalBatches {
				t.Fatalf("got %d rows, want %d", idx, batchRows*totalBatches)
			}
		})
	}
}

func TestStringTreeWriterDictionaryMemoryCap(t *testing.T) {
	tw, err := NewStringTreeWriter(CategoryString, CompressionNone{})
	if err != nil {
		t.Fatal(err)
	}
	// Each unique value is 16 KB, so 30% unique stays below DictionaryEncodingThreshold (0.49)
	// but rapidly exceeds DefaultMaxDictionaryBytes (32 MiB) and must switch to direct mode.
	bigPrefix := make([]byte, 16*1024)
	for i := range bigPrefix {
		bigPrefix[i] = 'a'
	}
	const uniqueCount = 300
	vals := make([][]byte, uniqueCount)
	for i := 0; i < uniqueCount; i++ {
		v := make([]byte, len(bigPrefix)+8)
		copy(v, bigPrefix)
		copy(v[len(bigPrefix):], fmt.Sprintf("%08d", i))
		vals[i] = v
	}
	// Wait until directSampleInterval multiples fire after unique bytes exceed 32 MiB.
	// 300 unique * 16 KB = ~4.8 MB unique, plus map/slice overhead is small; bump payload
	// to hit DefaultMaxDictionaryBytes well within 3072 rows.
	bigVal := make([]byte, 128*1024)
	for i := 0; i < 3072; i++ {
		key := fmt.Sprintf("k%04d", i%300) // ~10% unique (< 0.49)
		copy(bigVal, key)
		if err := tw.WriteBytesValue(bigVal); err != nil {
			t.Fatal(err)
		}
		if tw.streamingDirect {
			break
		}
	}
	if !tw.streamingDirect {
		t.Fatalf("expected StringTreeWriter to switch to streamingDirect when estimated dict memory exceeds %d (got %d)",
			DefaultMaxDictionaryBytes, tw.estimatedDictionaryMemory())
	}
}

func BenchmarkWriteRowVsBatch(b *testing.B) {
	schema, err := ParseSchema("struct<id:bigint,name:string,payload:string,score:double>")
	if err != nil {
		b.Fatal(err)
	}
	const batchSize = 4096
	ints := make([]int64, batchSize)
	floats := make([]float64, batchSize)
	names := make([]byte, 0, batchSize*16)
	nameOffs := make([]int32, 1, batchSize+1)
	payloads := make([]byte, 0, batchSize*64)
	payloadOffs := make([]int32, 1, batchSize+1)
	nameStrs := make([]string, batchSize)
	payloadStrs := make([]string, batchSize)
	for i := 0; i < batchSize; i++ {
		ints[i] = int64(i)
		floats[i] = float64(i) * 0.5
		ns := fmt.Sprintf("user-%06d", i)
		ps := fmt.Sprintf("log-entry-payload-%08d-abcdefghijklmnopqrstuvwxyz", i)
		nameStrs[i] = ns
		payloadStrs[i] = ps
		names = append(names, ns...)
		nameOffs = append(nameOffs, int32(len(names)))
		payloads = append(payloads, ps...)
		payloadOffs = append(payloadOffs, int32(len(payloads)))
	}

	b.Run("WriteRow", func(b *testing.B) {
		var buf bytes.Buffer
		w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionLz4{}))
		if err != nil {
			b.Fatal(err)
		}
		row := make([]interface{}, 4)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx := i % batchSize
			row[0] = ints[idx]
			row[1] = nameStrs[idx]
			row[2] = payloadStrs[idx]
			row[3] = floats[idx]
			if err := w.Write(row...); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		_ = w.Close()
	})

	b.Run("WriteBatch", func(b *testing.B) {
		var buf bytes.Buffer
		w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionLz4{}))
		if err != nil {
			b.Fatal(err)
		}
		cols := []ColumnData{
			{Ints: ints},
			{StrBytes: names, StrOffsets: nameOffs},
			{StrBytes: payloads, StrOffsets: payloadOffs},
			{Floats: floats},
		}
		b.ReportAllocs()
		b.ResetTimer()
		remaining := b.N
		for remaining > 0 {
			n := batchSize
			if remaining < n {
				n = remaining
			}
			if err := w.WriteBatch(n, cols); err != nil {
				b.Fatal(err)
			}
			remaining -= n
		}
		b.StopTimer()
		_ = w.Close()
	})
}

func TestDecimalBatchWriteZeroAllocsAndReuseSafety(t *testing.T) {
	schema, err := ParseSchema("struct<d:decimal(19,4)>")
	if err != nil {
		t.Fatal(err)
	}
	const batchRows = 256
	mant := make([]big.Int, batchRows)
	decs := make([]Decimal, batchRows)
	for i := 0; i < batchRows; i++ {
		mant[i].SetInt64(int64(i*12345 + 1))
		decs[i] = NewDecimal(&mant[i], 4)
	}
	cols := []ColumnData{{Decimals: decs}}

	// Verify zero per-batch allocations when DecimalTreeWriter writes pre-allocated big.Ints.
	wAlloc, err := NewWriter(io.Discard, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := wAlloc.WriteBatch(batchRows, cols); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(20, func() {
		if err := wAlloc.WriteBatch(batchRows, cols); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("WriteBatch decimal allocs/run = %v, want 0", allocs)
	}
	if err := wAlloc.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify caller big.Int mutation after WriteBatch does not corrupt statistics or data.
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	mant[0].SetInt64(10000) // 1.0000
	mant[1].SetInt64(50000) // 5.0000
	for i := 2; i < batchRows; i++ {
		mant[i].SetInt64(20000) // 2.0000
	}
	if err := w.WriteBatch(batchRows, cols); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < batchRows; i++ {
		mant[i].SetInt64(-999999)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ds := r.footer.GetStatistics()[1].GetDecimalStatistics()
	if ds.GetMinimum() != "1.0000" || ds.GetMaximum() != "5.0000" {
		t.Fatalf("decimal stats min/max = (%q, %q), want (1.0000, 5.0000)", ds.GetMinimum(), ds.GetMaximum())
	}
}
