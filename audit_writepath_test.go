package orc

import (
	"bytes"
	"io"
	"math"
	"testing"

	"github.com/klauspost/compress/flate"
)

func TestFindClosestNumBitsEdgeCases(t *testing.T) {
	ref := func(value int64) int {
		var count int
		for value != 0 {
			count++
			value = int64(uint64(value) >> 1)
		}
		return getClosestFixedBits(count)
	}
	cases := []int64{
		0, 1, 2, 3, 7, 8, 15, 16, 255, 256,
		(1 << 24) - 1, 1 << 24, (1 << 26) - 1, 1 << 26,
		(1 << 32) - 1, 1 << 32, (1 << 40) - 1, 1 << 48, 1 << 56,
		math.MaxInt64, -1, -2, math.MinInt64,
	}
	for _, v := range cases {
		if got, want := findClosestNumBits(v), ref(v); got != want {
			t.Fatalf("findClosestNumBits(%d) = %d, want %d", v, got, want)
		}
	}
}

func TestMultiStripeStatsIsolatedWithDisabledRowIndexStats(t *testing.T) {
	schema, err := ParseSchema("struct<id:bigint,name:string,ok:boolean>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionSnappy{}))
	if err != nil {
		t.Fatal(err)
	}

	// Verify row-index currentStatistics are disabled unconditionally across root and all column writers.
	if got := w.footer.GetRowIndexStride(); got != 0 {
		t.Fatalf("RowIndexStride = %d, want 0", got)
	}
	root, ok := w.treeWriter.(*StructTreeWriter)
	if !ok {
		t.Fatalf("root treeWriter type = %T, want *StructTreeWriter", w.treeWriter)
	}
	if root.currentStatistics != nil {
		t.Fatal("expected root currentStatistics to be nil when RowIndexStride == 0")
	}
	if len(w.treeWriters) == 0 {
		t.Fatal("expected registered treeWriters, got 0")
	}
	_ = w.treeWriters.forEach(func(id int, tw TreeWriter) error {
		inspector, ok := tw.(interface{ hasRowIndexStats() bool })
		if !ok {
			t.Fatalf("column %d treeWriter %T does not expose hasRowIndexStats", id, tw)
		}
		if inspector.hasRowIndexStats() {
			t.Fatalf("column %d (%T): expected currentStatistics to be nil when RowIndexStride == 0", id, tw)
		}
		return nil
	})

	// Stripe 0 via Write.
	if err := w.Write(int64(10), "alpha", true); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(int64(20), "beta", false); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}

	// Stripe 1 via WriteBatch.
	if err := w.WriteBatch(2, []ColumnData{
		{Ints: []int64{100, 200}},
		{Strings: []string{"gamma", "delta"}},
		{Bools: []bool{true, true}},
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
	if r.NumRows() != 4 {
		t.Fatalf("NumRows = %d, want 4", r.NumRows())
	}
	if len(r.metadata.StripeStats) != 2 {
		t.Fatalf("StripeStats count = %d, want 2", len(r.metadata.StripeStats))
	}
	// Stripe 0 int stats must stay [10, 20], sum=30 (isolated from stripe 1 via proto.Clone).
	s0 := r.metadata.StripeStats[0].ColStats[1].GetIntStatistics()
	if s0.GetMinimum() != 10 || s0.GetMaximum() != 20 || s0.GetSum() != 30 {
		t.Fatalf("stripe 0 int stats = (%d,%d,%d), want (10,20,30)", s0.GetMinimum(), s0.GetMaximum(), s0.GetSum())
	}
	s1 := r.metadata.StripeStats[1].ColStats[1].GetIntStatistics()
	if s1.GetMinimum() != 100 || s1.GetMaximum() != 200 || s1.GetSum() != 300 {
		t.Fatalf("stripe 1 int stats = (%d,%d,%d), want (100,200,300)", s1.GetMinimum(), s1.GetMaximum(), s1.GetSum())
	}
	total := r.footer.Statistics[1].GetIntStatistics()
	if total.GetMinimum() != 10 || total.GetMaximum() != 200 || total.GetSum() != 330 {
		t.Fatalf("footer int stats = (%d,%d,%d), want (10,200,330)", total.GetMinimum(), total.GetMaximum(), total.GetSum())
	}
}

func BenchmarkCompressionCodecs(b *testing.B) {
	payload := bytes.Repeat([]byte("orc-go-klauspost-compress-benchmark-payload-0123456789\n"), 12000)
	codecs := []struct {
		name  string
		codec CompressionCodec
	}{
		{"Zlib", CompressionZlib{Level: flate.DefaultCompression}},
		{"Snappy", CompressionSnappy{}},
		{"Lz4", CompressionLz4{}},
		{"Zstd", CompressionZstd{}},
	}
	for _, tc := range codecs {
		b.Run(tc.name, func(b *testing.B) {
			var buf bytes.Buffer
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				buf.Reset()
				enc := tc.codec.Encoder(&buf)
				if _, err := enc.Write(payload); err != nil {
					b.Fatal(err)
				}
				if err := enc.Close(); err != nil {
					b.Fatal(err)
				}
				if _, err := io.Copy(io.Discard, tc.codec.Decoder(bytes.NewReader(buf.Bytes()))); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
