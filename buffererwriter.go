package orc

import (
	"bytes"
	"fmt"
)

// BufferedWriter buffers stream bytes and compresses them into ORC-framed chunks
// once the configured block size is reached or on Flush/Close.
//
// BufferedWriter is not safe for concurrent use; callers accessing a
// BufferedWriter directly from multiple goroutines must synchronize externally.
type BufferedWriter struct {
	uncompressedBuffer *bytes.Buffer
	encodedBuffer      *bytes.Buffer
	codec              CompressionCodec
	chunkSize          int
	checkpoint         uint64
	written            uint64
	raw                bool
}

// NewBufferedWriter returns a new BufferedWriter using the provided
// CompressionCodec.
func NewBufferedWriter(codec CompressionCodec) *BufferedWriter {
	if codec == nil {
		codec = CompressionNone{}
	}
	raw := false
	switch codec.(type) {
	case CompressionNone:
		raw = true
	}
	return &BufferedWriter{
		codec:              codec,
		uncompressedBuffer: &bytes.Buffer{},
		encodedBuffer:      &bytes.Buffer{},
		chunkSize:          codecBlockSize(codec),
		raw:                raw,
	}
}

// WriteByte writes a byte to the underlying buffer.
// If the desired chunk size is reached, the buffer is compressed.
func (b *BufferedWriter) WriteByte(c byte) error {
	if b.raw {
		if err := b.encodedBuffer.WriteByte(c); err != nil {
			return err
		}
		b.written++
		return nil
	}
	if b.uncompressedBuffer.Len() == b.chunkSize {
		if err := b.spill(); err != nil {
			return err
		}
	}
	return b.uncompressedBuffer.WriteByte(c)
}

// Write writes the provided byte slice to the underlying buffer.
// If the desired chunk size is reached, the buffer is compressed.
func (b *BufferedWriter) Write(p []byte) (int, error) {
	if b.raw {
		n, err := b.encodedBuffer.Write(p)
		b.written += uint64(n)
		return n, err
	}
	pos := 0
	l := len(p)
	for l != 0 {
		if b.uncompressedBuffer.Len() == b.chunkSize {
			if err := b.spill(); err != nil {
				return pos, err
			}
		}
		space := b.chunkSize - b.uncompressedBuffer.Len()
		n := l
		if n > space {
			n = space
		}
		w, err := b.uncompressedBuffer.Write(p[pos : pos+n])
		if err != nil {
			return pos, err
		}
		pos += w
		l -= w
	}
	return pos, nil
}

// WriteString writes a string to the underlying buffer without copying it into a byte slice first.
func (b *BufferedWriter) WriteString(s string) (int, error) {
	if b.raw {
		n, err := b.encodedBuffer.WriteString(s)
		b.written += uint64(n)
		return n, err
	}
	pos := 0
	total := len(s)
	for pos < total {
		if b.uncompressedBuffer.Len() == b.chunkSize {
			if err := b.spill(); err != nil {
				return pos, err
			}
		}
		space := b.chunkSize - b.uncompressedBuffer.Len()
		n := total - pos
		if n > space {
			n = space
		}
		if _, err := b.uncompressedBuffer.WriteString(s[pos : pos+n]); err != nil {
			return pos, err
		}
		pos += n
	}
	return pos, nil
}

// spill compresses buffered bytes directly into the encoded buffer without an
// intermediate io.Copy scratch buffer.
func (b *BufferedWriter) spill() error {
	if b.raw {
		return nil
	}
	l := b.uncompressedBuffer.Len()
	if l == 0 {
		return nil
	}
	encoder := b.codec.Encoder(b.encodedBuffer)
	n, err := encoder.Write(b.uncompressedBuffer.Bytes())
	if err != nil {
		return err
	}
	if n != l {
		return fmt.Errorf("Expected to write %d bytes, wrote %d", l, n)
	}
	b.uncompressedBuffer.Reset()
	if err := encoder.Close(); err != nil {
		return err
	}
	b.written += uint64(n)
	return nil
}

func (b *BufferedWriter) Positions() []uint64 {
	//TODO: Do we still need the checkpoint?
	switch b.codec.(type) {
	case CompressionNone:
		checkpoint := b.checkpoint
		b.checkpoint = b.written
		return []uint64{checkpoint}
	default:
		//TODO: check if this is correct
		checkpoint := b.checkpoint
		b.checkpoint = b.written
		return []uint64{checkpoint}
	}
}

func (b *BufferedWriter) Flush() error {
	return b.spill()
}

func (b *BufferedWriter) Read(p []byte) (int, error) {
	return b.encodedBuffer.Read(p)
}

func (b *BufferedWriter) Len() int {
	return b.encodedBuffer.Len() + b.uncompressedBuffer.Len()
}

// Close flushes any buffered bytes to the underlying writer.
func (b *BufferedWriter) Close() error {
	return b.spill()
}

// Reset resets the underlying buffers.
func (b *BufferedWriter) Reset() {
	b.encodedBuffer.Reset()
	b.uncompressedBuffer.Reset()
	b.written = 0
}
