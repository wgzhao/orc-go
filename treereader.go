package orc

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/wgzhao/orc-go/proto"
)

var (
	unsupportedFormat = errors.New("unsupported format")
)

// TreeReader is an interface that provides methods for reading an individual stream.
type TreeReader interface {
	Next() bool
	Value() interface{}
	Err() error
}

// BaseTreeReader wraps a *BooleanReader and is used for reading the Present stream
// in all TreeReader implementations.
type BaseTreeReader struct {
	*BooleanReader
}

// NewBaseTreeReader return a new BaseTreeReader from the provided io.Reader.
func NewBaseTreeReader(r io.Reader) BaseTreeReader {
	if r == nil {
		return BaseTreeReader{}
	}
	return BaseTreeReader{NewBooleanReader(bufio.NewReader(r))}
}

// Next returns the next available value.
func (b BaseTreeReader) Next() bool {
	if b.BooleanReader != nil {
		return b.BooleanReader.Next()
	}
	return true
}

// IsPresent returns true if a value is available and is present in the stream.
func (b BaseTreeReader) IsPresent() bool {
	if b.BooleanReader != nil {
		return b.BooleanReader.Bool()
	}
	return true
}

// Err returns the last error to occur.
func (b BaseTreeReader) Err() error {
	if b.BooleanReader != nil {
		return b.BooleanReader.Err()
	}
	return nil
}

func wrapBufferedReader(r io.Reader) io.Reader {
	if r == nil {
		return nil
	}
	if _, ok := r.(*bufio.Reader); ok {
		return r
	}
	return bufio.NewReader(r)
}

// IntegerReader is an interface that provides methods for reading an
// integer stream that uses V1 or V2 encoding methods.
type IntegerReader interface {
	TreeReader
	Int() int64
}

// IntegerTreeReader is a TreeReader that can read Integer type streams.
type IntegerTreeReader struct {
	BaseTreeReader
	IntegerReader
	val int64
}

// Next implements the TreeReader interface.
func (i *IntegerTreeReader) Next() bool {
	if i.Err() != nil {
		return false
	}
	if !i.BaseTreeReader.Next() {
		i.val = 0
		return false
	}
	if !i.BaseTreeReader.IsPresent() {
		i.val = 0
		return true
	}
	if !i.IntegerReader.Next() {
		i.val = 0
		return false
	}
	v := i.IntegerReader.Int()
	if i.IntegerReader.Err() != nil {
		i.val = 0
		return false
	}
	i.val = v
	return true
}

// Int returns the current row's cached int64 value.
func (i *IntegerTreeReader) Int() int64 {
	return i.val
}

// Value implements the TreeReader interface.
func (i *IntegerTreeReader) Value() interface{} {
	if !i.BaseTreeReader.IsPresent() {
		return nil
	}
	return i.val
}

// Err implements the TreeReader interface.
func (i *IntegerTreeReader) Err() error {
	if err := i.IntegerReader.Err(); err != nil {
		return err
	}
	return i.BaseTreeReader.Err()
}

// NewIntegerTreeReader returns a new IntegerReader or an error if one occurs.
func NewIntegerTreeReader(present, data io.Reader, encoding *proto.ColumnEncoding) (*IntegerTreeReader, error) {
	ireader, err := createIntegerReader(encoding.GetKind(), data, true, false)
	if err != nil {
		return nil, err
	}
	return &IntegerTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		IntegerReader:  ireader,
	}, nil
}

func createIntegerReader(kind proto.ColumnEncoding_Kind, in io.Reader, signed, skipCorrupt bool) (IntegerReader, error) {
	if in == nil {
		return nil, errors.New("integer stream is missing")
	}
	switch kind {
	case proto.ColumnEncoding_DIRECT_V2, proto.ColumnEncoding_DICTIONARY_V2:
		return NewRunLengthIntegerReaderV2(bufio.NewReader(in), signed, skipCorrupt), nil
	case proto.ColumnEncoding_DIRECT, proto.ColumnEncoding_DICTIONARY:
		return NewRunLengthIntegerReader(bufio.NewReader(in), signed), nil
	default:
		return nil, fmt.Errorf("unknown encoding: %s", kind)
	}
}

func readExactBytes(r io.Reader, n int) ([]byte, error) {
	if n < 0 {
		return nil, ErrCorrupt
	}
	if n == 0 {
		return []byte{}, nil
	}
	// Fast path for typical string/binary sizes: single exact allocation via io.ReadFull.
	if n <= 64<<10 {
		buf := make([]byte, n)
		read, err := io.ReadFull(r, buf)
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, fmt.Errorf("read unexpected number of bytes: %v expected: %v: %w", read, n, err)
		}
		return buf, nil
	}
	// Large lengths grow incrementally via io.CopyN so corrupt length headers cannot OOM.
	var buf bytes.Buffer
	read, err := io.CopyN(&buf, r, int64(n))
	if err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("read unexpected number of bytes: %v expected: %v: %w", read, n, err)
	}
	return buf.Bytes(), nil
}

const (
	// TimestampBaseSeconds is 1 January 2015, the base value for all timestamp values.
	TimestampBaseSeconds int64 = 1420070400
)

// TimestampTreeReader is a TreeReader implementation that reads timestamp type columns.
type TimestampTreeReader struct {
	BaseTreeReader
	data           IntegerReader
	secondary      IntegerReader
	baseTimestamp  int64
	writerLocation *time.Location
	val            time.Time
}

// Next implements the TreeReader interface.
func (t *TimestampTreeReader) Next() bool {
	if t.Err() != nil {
		return false
	}
	if !t.BaseTreeReader.Next() {
		t.val = time.Time{}
		return false
	}
	if !t.BaseTreeReader.IsPresent() {
		t.val = time.Time{}
		return true
	}
	if !t.data.Next() || !t.secondary.Next() {
		t.val = time.Time{}
		return false
	}
	nanos := t.secondary.Int()
	if t.secondary.Err() != nil {
		t.val = time.Time{}
		return false
	}
	zeros := nanos & 0x7
	nanos = nanos >> 3
	if zeros != 0 {
		for i := int64(0); i <= zeros; i++ {
			nanos = nanos * 10
		}
	}
	dataSecs := t.data.Int()
	if t.data.Err() != nil {
		t.val = time.Time{}
		return false
	}
	seconds := t.baseTimestamp + dataSecs
	// Old ORC writers split pre-epoch timestamps using truncated seconds and
	// positive nanoseconds, which requires subtracting a second to recover the
	// intended instant.
	if seconds < 0 && nanos > 999999 {
		seconds--
	}
	ts := time.Unix(seconds, nanos)
	if t.writerLocation != nil && t.writerLocation != time.UTC {
		// Timestamps are stored as wall clock values in the writer timezone.
		// Normalize them to the equivalent UTC wall clock value.
		_, offset := ts.In(t.writerLocation).Zone()
		ts = time.Unix(seconds+int64(offset), nanos)
	}
	t.val = ts.UTC()
	return true
}

// Timestamp returns the current row's cached timestamp value.
func (t *TimestampTreeReader) Timestamp() time.Time {
	return t.val
}

// Value implements the TreeReader interface.
func (t *TimestampTreeReader) Value() interface{} {
	if !t.BaseTreeReader.IsPresent() {
		return nil
	}
	return t.val
}

// Err implements the TreeReader interface.
func (t *TimestampTreeReader) Err() error {
	if err := t.data.Err(); err != nil {
		return err
	}
	if err := t.secondary.Err(); err != nil {
		return err
	}
	return t.BaseTreeReader.Err()
}

// NewTimestampTreeReader returns a new TimestampTreeReader along with any error that occurs.
func NewTimestampTreeReader(present, data, secondary io.Reader, encoding *proto.ColumnEncoding) (*TimestampTreeReader, error) {
	return newTimestampTreeReader(present, data, secondary, encoding, time.UTC)
}

func newTimestampTreeReader(present, data, secondary io.Reader, encoding *proto.ColumnEncoding, writerLocation *time.Location) (*TimestampTreeReader, error) {
	dataReader, err := createIntegerReader(encoding.GetKind(), data, true, false)
	if err != nil {
		return nil, err
	}
	secondaryReader, err := createIntegerReader(encoding.GetKind(), secondary, false, false)
	if err != nil {
		return nil, err
	}
	if writerLocation == nil {
		writerLocation = time.UTC
	}
	return &TimestampTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		data:           dataReader,
		secondary:      secondaryReader,
		baseTimestamp:  time.Date(2015, 1, 1, 0, 0, 0, 0, writerLocation).Unix(),
		writerLocation: writerLocation,
	}, nil
}

func writerLocation(name string) (*time.Location, error) {
	switch name {
	case "", "UTC", "GMT", "Etc/UTC", "Etc/GMT":
		return time.UTC, nil
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("invalid writer timezone %q: %w", name, err)
	}
	return loc, nil
}

// DateTreeReader is a TreeReader implementation that can read date column types.
type DateTreeReader struct {
	*IntegerTreeReader
}

// Date is a date value represented by an underlying time.Time.
type Date struct {
	time.Time
}

// Date returns the current row's cached date value as a Date.
func (d *DateTreeReader) Date() Date {
	return Date{time.Unix(86400*d.Int(), 0).UTC()}
}

// Value implements the TreeReader interface.
func (d *DateTreeReader) Value() interface{} {
	if !d.BaseTreeReader.IsPresent() {
		return nil
	}
	return d.Date()
}

// NewDateTreeReader returns a new DateTreeReader along with any error that occurs.
func NewDateTreeReader(present, data io.Reader, encoding *proto.ColumnEncoding) (*DateTreeReader, error) {
	reader, err := NewIntegerTreeReader(present, data, encoding)
	if err != nil {
		return nil, err
	}
	return &DateTreeReader{reader}, nil
}

// StringTreeReader is an interface that provides methods for reading a string stream.
type StringTreeReader interface {
	TreeReader
	String() string
}

// NewStringTreeReader returns a StringTreeReader implementation along with any error that occurs.
func NewStringTreeReader(present, data, length, dictionary io.Reader, encoding *proto.ColumnEncoding) (StringTreeReader, error) {
	switch kind := encoding.GetKind(); kind {
	case proto.ColumnEncoding_DIRECT, proto.ColumnEncoding_DIRECT_V2:
		return NewStringDirectTreeReader(present, data, length, kind)
	case proto.ColumnEncoding_DICTIONARY, proto.ColumnEncoding_DICTIONARY_V2:
		return NewStringDictionaryTreeReader(present, data, length, dictionary, encoding)
	}
	return nil, fmt.Errorf("unsupported column encoding: %s", encoding.GetKind())
}

// StringDirectTreeReader is a StringTreeReader implementation that can read direct
// encoded string type columns.
type StringDirectTreeReader struct {
	BaseTreeReader
	length IntegerReader
	data   io.Reader
	val    string
	err    error
}

func NewStringDirectTreeReader(present, data, length io.Reader, kind proto.ColumnEncoding_Kind) (*StringDirectTreeReader, error) {
	ireader, err := createIntegerReader(kind, length, false, false)
	if err != nil {
		return nil, err
	}
	return &StringDirectTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		length:         ireader,
		data:           wrapBufferedReader(data),
	}, nil
}

func (s *StringDirectTreeReader) Next() bool {
	if s.err != nil {
		return false
	}
	if !s.BaseTreeReader.Next() {
		return false
	}
	if !s.BaseTreeReader.IsPresent() {
		s.val = ""
		return true
	}
	if !s.length.Next() {
		return false
	}
	l := int(s.length.Int())
	if s.length.Err() != nil {
		return false
	}
	byt, err := readExactBytes(s.data, l)
	if err != nil {
		s.err = err
		s.val = ""
		return false
	}
	if l == 0 {
		s.val = ""
	} else {
		s.val = string(byt)
	}
	return true
}

func (s *StringDirectTreeReader) String() string {
	return s.val
}

func (s *StringDirectTreeReader) Value() interface{} {
	if !s.BaseTreeReader.IsPresent() {
		return nil
	}
	return s.val
}

func (s *StringDirectTreeReader) Err() error {
	if s.err != nil {
		return s.err
	}
	if err := s.length.Err(); err != nil {
		return err
	}
	return s.BaseTreeReader.Err()
}

type StringDictionaryTreeReader struct {
	BaseTreeReader
	dictionaryOffsets []int
	dictionaryLength  []int
	reader            IntegerReader
	dictionaryBytes   []byte
	val               string
	err               error
}

func NewStringDictionaryTreeReader(present, data, length, dictionary io.Reader, encoding *proto.ColumnEncoding) (*StringDictionaryTreeReader, error) {
	ireader, err := createIntegerReader(encoding.GetKind(), data, false, false)
	if err != nil {
		return nil, err
	}
	r := &StringDictionaryTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		reader:         ireader,
	}
	if dictionary != nil && encoding != nil {
		err := r.readDictionaryStream(dictionary)
		if err != nil {
			return nil, err
		}
		if length != nil {
			err = r.readDictionaryLength(length, encoding)
			if err != nil {
				return nil, err
			}
		}
	}
	return r, nil
}

func (s *StringDictionaryTreeReader) readDictionaryStream(dictionary io.Reader) error {
	var buf bytes.Buffer
	n, err := io.Copy(&buf, io.LimitReader(dictionary, maxStripeStreamSize+1))
	if err != nil {
		return err
	}
	if n > maxStripeStreamSize {
		return fmt.Errorf("dictionary exceeds limit of %d bytes", int64(maxStripeStreamSize))
	}
	s.dictionaryBytes = buf.Bytes()
	return nil
}

func (s *StringDictionaryTreeReader) readDictionaryLength(length io.Reader, encoding *proto.ColumnEncoding) error {
	lreader, err := createIntegerReader(encoding.GetKind(), length, false, false)
	if err != nil {
		return err
	}
	offset := 0
	for lreader.Next() {
		l := int(lreader.Int())
		if l < 0 || offset > int(^uint(0)>>1)-l {
			return fmt.Errorf("invalid dictionary entry length %d", l)
		}
		s.dictionaryLength = append(s.dictionaryLength, l)
		s.dictionaryOffsets = append(s.dictionaryOffsets, offset)
		offset += l
	}
	if err := lreader.Err(); err != nil && err != io.EOF {
		return err
	}
	return nil
}

func (s *StringDictionaryTreeReader) Next() bool {
	if s.err != nil {
		return false
	}
	if !s.BaseTreeReader.Next() {
		return false
	}
	if !s.BaseTreeReader.IsPresent() {
		s.val = ""
		return true
	}
	if !s.reader.Next() {
		return false
	}
	i := s.reader.Int()
	if s.reader.Err() != nil {
		return false
	}
	offset, length := s.getIndexLength(int(i))
	if s.err != nil {
		s.val = ""
		return false
	}
	if offset < 0 || length < 0 || offset > len(s.dictionaryBytes) || length > len(s.dictionaryBytes)-offset {
		s.err = fmt.Errorf("invalid offset:%v or length:%v, greater than dictionary size:%v", offset, length, len(s.dictionaryBytes))
		s.val = ""
		return false
	}
	s.val = string(s.dictionaryBytes[offset : offset+length])
	return true
}

func (s *StringDictionaryTreeReader) getIndexLength(i int) (int, int) {
	if i >= len(s.dictionaryLength) || i < 0 {
		s.err = fmt.Errorf("invalid integer value: %v expecting values between 0...%v", i, len(s.dictionaryLength))
		return 0, 0
	}
	if i >= len(s.dictionaryOffsets) || i < 0 {
		s.err = fmt.Errorf("invalid integer value: %v expecting values between 0...%v", i, len(s.dictionaryOffsets))
		return 0, 0
	}
	return s.dictionaryOffsets[i], s.dictionaryLength[i]
}

func (s *StringDictionaryTreeReader) String() string {
	return s.val
}

func (s *StringDictionaryTreeReader) Value() interface{} {
	if !s.BaseTreeReader.IsPresent() {
		return nil
	}
	return s.val
}

func (s *StringDictionaryTreeReader) Err() error {
	if s.err != nil {
		return s.err
	}
	if err := s.reader.Err(); err != nil {
		return err
	}
	return s.BaseTreeReader.Err()
}

type BooleanTreeReader struct {
	BaseTreeReader
	*BooleanReader
}

func (b *BooleanTreeReader) Next() bool {
	if b.Err() != nil {
		return false
	}
	if !b.BaseTreeReader.Next() {
		return false
	}
	if !b.BaseTreeReader.IsPresent() {
		return true
	}
	return b.BooleanReader.Next()
}

func (b *BooleanTreeReader) Value() interface{} {
	if !b.BaseTreeReader.IsPresent() {
		return nil
	}
	return b.Bool()
}

func (b *BooleanTreeReader) Err() error {
	if err := b.BooleanReader.Err(); err != nil {
		return err
	}
	return b.BaseTreeReader.Err()
}

func NewBooleanTreeReader(present, data io.Reader, encoding *proto.ColumnEncoding) (*BooleanTreeReader, error) {
	return &BooleanTreeReader{
		NewBaseTreeReader(present),
		NewBooleanReader(bufio.NewReader(data)),
	}, nil
}

type ByteTreeReader struct {
	BaseTreeReader
	*RunLengthByteReader
	val byte
}

func (b *ByteTreeReader) Next() bool {
	if b.Err() != nil {
		return false
	}
	if !b.BaseTreeReader.Next() {
		b.val = 0
		return false
	}
	if !b.BaseTreeReader.IsPresent() {
		b.val = 0
		return true
	}
	if !b.RunLengthByteReader.Next() {
		b.val = 0
		return false
	}
	v := b.RunLengthByteReader.Byte()
	if b.RunLengthByteReader.Err() != nil {
		b.val = 0
		return false
	}
	b.val = v
	return true
}

func (b *ByteTreeReader) Byte() byte {
	return b.val
}

func (b *ByteTreeReader) Value() interface{} {
	if !b.BaseTreeReader.IsPresent() {
		return nil
	}
	return int8(b.val)
}

func (b *ByteTreeReader) Err() error {
	if err := b.RunLengthByteReader.Err(); err != nil {
		return err
	}
	return b.BaseTreeReader.Err()
}

func NewByteTreeReader(present, data io.Reader, encoding *proto.ColumnEncoding) (*ByteTreeReader, error) {
	return &ByteTreeReader{
		BaseTreeReader:      NewBaseTreeReader(present),
		RunLengthByteReader: NewRunLengthByteReader(bufio.NewReader(data)),
	}, nil
}

// MapTreeReader is a TreeReader that reads from map encoded columns.
type MapTreeReader struct {
	BaseTreeReader
	length IntegerReader
	key    TreeReader
	value  TreeReader
	val    []MapEntry
	err    error
}

// Next returns true if another row is available.
func (m *MapTreeReader) Next() bool {
	if m.err != nil {
		return false
	}
	if !m.BaseTreeReader.Next() {
		return false
	}
	if !m.BaseTreeReader.IsPresent() {
		m.val = nil
		return true
	}
	if !m.length.Next() {
		return false
	}
	l := int(m.length.Int())
	if m.length.Err() != nil {
		return false
	}
	if l < 0 {
		m.err = fmt.Errorf("invalid negative map length: %d", l)
		m.val = nil
		return false
	}
	initialCap := l
	if initialCap > 1024 {
		initialCap = 1024
	}
	kv := make([]MapEntry, 0, initialCap)
	for i := 0; i < l; i++ {
		if !m.key.Next() {
			if err := m.key.Err(); err != nil && err != io.EOF {
				m.err = err
			} else {
				m.err = io.ErrUnexpectedEOF
			}
			m.val = nil
			return false
		}
		if !m.value.Next() {
			if err := m.value.Err(); err != nil && err != io.EOF {
				m.err = err
			} else {
				m.err = io.ErrUnexpectedEOF
			}
			m.val = nil
			return false
		}
		kv = append(kv, MapEntry{
			Key:   m.key.Value(),
			Value: m.value.Value(),
		})
	}
	m.val = kv
	return true
}

// MapEntry is an individual entry in a Map.
type MapEntry struct {
	Key   interface{} `json:"key"`
	Value interface{} `json:"value"`
}

// Map returns the current row's cached slice of MapEntries.
func (m *MapTreeReader) Map() []MapEntry {
	return m.val
}

// Err implements the TreeReader interface.
func (m *MapTreeReader) Err() error {
	if m.err != nil {
		return m.err
	}
	if err := m.length.Err(); err != nil {
		return err
	}
	if err := m.key.Err(); err != nil {
		return err
	}
	if err := m.value.Err(); err != nil {
		return err
	}
	return m.BaseTreeReader.Err()
}

// Value implements the TreeReader interface, returning the current row's value.
func (m *MapTreeReader) Value() interface{} {
	if !m.BaseTreeReader.IsPresent() {
		return nil
	}
	return m.val
}

// NewMapTreeReader returns a new instance of a MapTreeReader.
func NewMapTreeReader(present, length io.Reader, key, value TreeReader, encoding *proto.ColumnEncoding) (*MapTreeReader, error) {
	lengthReader, err := createIntegerReader(encoding.GetKind(), length, false, false)
	if err != nil {
		return nil, err
	}
	return &MapTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		length:         lengthReader,
		key:            key,
		value:          value,
	}, nil
}

type ListTreeReader struct {
	BaseTreeReader
	length IntegerReader
	value  TreeReader
	val    []interface{}
	err    error
}

func (r *ListTreeReader) Next() bool {
	if r.err != nil {
		return false
	}
	if !r.BaseTreeReader.Next() {
		return false
	}
	if !r.BaseTreeReader.IsPresent() {
		r.val = nil
		return true
	}
	if !r.length.Next() {
		return false
	}
	l := int(r.length.Int())
	if r.length.Err() != nil {
		return false
	}
	if l < 0 {
		r.err = fmt.Errorf("invalid negative list length: %d", l)
		r.val = nil
		return false
	}
	initialCap := l
	if initialCap > 1024 {
		initialCap = 1024
	}
	ls := make([]interface{}, 0, initialCap)
	for i := 0; i < l; i++ {
		if !r.value.Next() {
			if err := r.value.Err(); err != nil && err != io.EOF {
				r.err = err
			} else {
				r.err = io.ErrUnexpectedEOF
			}
			r.val = nil
			return false
		}
		ls = append(ls, r.value.Value())
	}
	r.val = ls
	return true
}

func (r *ListTreeReader) List() []interface{} {
	return r.val
}

func (r *ListTreeReader) Value() interface{} {
	if !r.BaseTreeReader.IsPresent() {
		return nil
	}
	return r.val
}

func (r *ListTreeReader) Err() error {
	if r.err != nil {
		return r.err
	}
	if err := r.length.Err(); err != nil {
		return err
	}
	if err := r.value.Err(); err != nil {
		return err
	}
	return r.BaseTreeReader.Err()
}

func NewListTreeReader(present, length io.Reader, value TreeReader, encoding *proto.ColumnEncoding) (*ListTreeReader, error) {
	lengthReader, err := createIntegerReader(encoding.GetKind(), length, false, false)
	if err != nil {
		return nil, err
	}
	return &ListTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		length:         lengthReader,
		value:          value,
	}, nil
}

type StructTreeReader struct {
	BaseTreeReader
	children map[string]TreeReader
}

func (s *StructTreeReader) Next() bool {
	if !s.BaseTreeReader.Next() {
		return false
	}
	if !s.BaseTreeReader.IsPresent() {
		return true
	}
	for _, v := range s.children {
		if !v.Next() {
			return false
		}
	}
	return true
}

type Struct map[string]interface{}

func (s *StructTreeReader) Struct() Struct {
	st := make(map[string]interface{}, len(s.children))
	for k, v := range s.children {
		st[k] = v.Value()
	}
	return st
}

func (s *StructTreeReader) Value() interface{} {
	if !s.BaseTreeReader.IsPresent() {
		return nil
	}
	return s.Struct()
}

func (s *StructTreeReader) Err() error {
	for _, child := range s.children {
		if err := child.Err(); err != nil {
			return err
		}
	}
	return s.BaseTreeReader.Err()
}

func NewStructTreeReader(present io.Reader, children map[string]TreeReader) (*StructTreeReader, error) {
	return &StructTreeReader{
		NewBaseTreeReader(present),
		children,
	}, nil
}

type FloatTreeReader struct {
	BaseTreeReader
	io.Reader
	bytesPerValue int
	buf           [8]byte
	valFloat      Float
	valDouble     Double
	err           error
}

func (r *FloatTreeReader) Next() bool {
	if r.err != nil {
		return false
	}
	if !r.BaseTreeReader.Next() {
		r.valFloat = 0
		r.valDouble = 0
		return false
	}
	if !r.BaseTreeReader.IsPresent() {
		r.valFloat = 0
		r.valDouble = 0
		return true
	}
	if r.bytesPerValue == 4 {
		bs := r.buf[:4]
		if _, err := io.ReadFull(r.Reader, bs); err != nil {
			if err == io.EOF && r.BooleanReader != nil {
				err = io.ErrUnexpectedEOF
			}
			r.err = err
			r.valFloat = 0
			return false
		}
		r.valFloat = Float(math.Float32frombits(binary.LittleEndian.Uint32(bs)))
		return true
	}
	bs := r.buf[:8]
	if _, err := io.ReadFull(r.Reader, bs); err != nil {
		if err == io.EOF && r.BooleanReader != nil {
			err = io.ErrUnexpectedEOF
		}
		r.err = err
		r.valDouble = 0
		return false
	}
	r.valDouble = Double(math.Float64frombits(binary.LittleEndian.Uint64(bs)))
	return true
}

func (r *FloatTreeReader) Float() Float {
	return r.valFloat
}

// Double is ORC double type i.e. a float64.
type Double float64

// Double returns the current row's cached Double value.
func (r *FloatTreeReader) Double() Double {
	return r.valDouble
}

func (r *FloatTreeReader) Value() interface{} {
	if !r.BaseTreeReader.IsPresent() {
		return nil
	}
	if r.bytesPerValue == 4 {
		return r.valFloat
	}
	return r.valDouble
}

func (r *FloatTreeReader) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.BaseTreeReader.Err()
}

func NewFloatTreeReader(bytesPerValue int, present, data io.Reader, encoding *proto.ColumnEncoding) (*FloatTreeReader, error) {
	return &FloatTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		Reader:         wrapBufferedReader(data),
		bytesPerValue:  bytesPerValue,
	}, nil
}

// BinaryTreeReader is a TreeReader that reads a Binary type column.
type BinaryTreeReader struct {
	BaseTreeReader
	length IntegerReader
	data   io.Reader
	val    []byte
	err    error
}

func (r *BinaryTreeReader) Next() bool {
	if r.err != nil {
		return false
	}
	if !r.BaseTreeReader.Next() {
		return false
	}
	if !r.BaseTreeReader.IsPresent() {
		r.val = nil
		return true
	}
	if !r.length.Next() {
		return false
	}
	l := int(r.length.Int())
	if r.length.Err() != nil {
		return false
	}
	b, err := readExactBytes(r.data, l)
	if err != nil {
		r.err = err
		r.val = nil
		return false
	}
	r.val = b
	return true
}

func (r *BinaryTreeReader) Binary() []byte {
	return r.val
}

func (r *BinaryTreeReader) Value() interface{} {
	if !r.BaseTreeReader.IsPresent() {
		return nil
	}
	return r.val
}

func (r *BinaryTreeReader) Err() error {
	if r.err != nil {
		return r.err
	}
	if err := r.length.Err(); err != nil {
		return err
	}
	return r.BaseTreeReader.Err()
}

func NewBinaryTreeReader(present, data, length io.Reader, encoding *proto.ColumnEncoding) (*BinaryTreeReader, error) {
	lengthReader, err := createIntegerReader(encoding.GetKind(), length, false, false)
	if err != nil {
		return nil, err
	}
	return &BinaryTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		length:         lengthReader,
		data:           wrapBufferedReader(data),
	}, nil
}

// UnionTreeReader is a TreeReader that reads a Union type column.
type UnionTreeReader struct {
	BaseTreeReader
	data     *RunLengthByteReader
	children []TreeReader
	val      UnionValue
	err      error
}

// NewUnionTreeReader returns a new instance of a UnionTreeReader or an error if one occurs.
func NewUnionTreeReader(present, data io.Reader, children []TreeReader) (*UnionTreeReader, error) {
	return &UnionTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		data:           NewRunLengthByteReader(bufio.NewReader(data)),
		children:       children,
	}, nil
}

// Next returns true if another value is available.
func (u *UnionTreeReader) Next() bool {
	if u.err != nil {
		return false
	}
	if !u.BaseTreeReader.Next() {
		u.val = UnionValue{}
		return false
	}
	if !u.BaseTreeReader.IsPresent() {
		u.val = UnionValue{}
		return true
	}
	if !u.data.Next() {
		u.val = UnionValue{}
		return false
	}
	i := int(u.data.Byte())
	if u.data.Err() != nil {
		u.val = UnionValue{}
		return false
	}
	if i < 0 || i >= len(u.children) {
		u.err = fmt.Errorf("unexpected tag offset: %v expected < %v", i, len(u.children))
		u.val = UnionValue{}
		return false
	}
	if !u.children[i].Next() {
		if err := u.children[i].Err(); err != nil && err != io.EOF {
			u.err = err
		} else {
			u.err = fmt.Errorf("no value available in union child column: %v", i)
		}
		u.val = UnionValue{}
		return false
	}
	u.val = UnionValue{
		Tag:   i,
		Value: u.children[i].Value(),
	}
	return true
}

type UnionValue struct {
	Tag   int         `json:"tag"`
	Value interface{} `json:"value"`
}

// Value returns the current row's cached value as an interface{}.
func (u *UnionTreeReader) Value() interface{} {
	if !u.BaseTreeReader.IsPresent() {
		return nil
	}
	return u.val
}

// Err returns the last error to have occurred.
func (u *UnionTreeReader) Err() error {
	if u.err != nil {
		return u.err
	}
	if err := u.data.Err(); err != nil {
		return err
	}
	for _, child := range u.children {
		if err := child.Err(); err != nil {
			return err
		}
	}
	return u.BaseTreeReader.Err()
}

// DecimalTreeReader is a TreeReader that reads a Decimal type column.
type DecimalTreeReader struct {
	BaseTreeReader
	data      io.ByteReader
	secondary IntegerReader
	err       error
	nextVal   Decimal
	precision int
	scale     int
}

// NewDecimalTreeReader returns a new instances of a DecimalTreeReader or an error if one occurs.
func NewDecimalTreeReader(present, data, secondary io.Reader, encoding *proto.ColumnEncoding, precision, scale int) (*DecimalTreeReader, error) {
	ireader, err := createIntegerReader(encoding.GetKind(), secondary, true, false)
	if err != nil {
		return nil, err
	}
	return &DecimalTreeReader{
		BaseTreeReader: NewBaseTreeReader(present),
		data:           bufio.NewReader(data),
		secondary:      ireader,
		precision:      precision,
		scale:          scale,
	}, nil
}

// Next returns true if a value is available.
func (d *DecimalTreeReader) Next() bool {
	if d.err != nil {
		return false
	}
	if !d.BaseTreeReader.Next() {
		d.nextVal = Decimal{}
		return false
	}
	if !d.BaseTreeReader.IsPresent() {
		d.nextVal = Decimal{}
		return true
	}
	if !d.secondary.Next() {
		d.nextVal = Decimal{}
		return false
	}
	mant, err := decodeBase128Varint(d.data)
	if err != nil {
		d.err = err
		d.nextVal = Decimal{}
		return false
	}
	scale := d.secondary.Int()
	if d.secondary.Err() != nil {
		d.nextVal = Decimal{}
		return false
	}
	d.nextVal = NewDecimal(mant, scale)
	return true
}

// Decimal returns the current row's cached decimal value.
func (d *DecimalTreeReader) Decimal() Decimal {
	return d.nextVal
}

// Value returns the current row's cached decimal value as an interface{}.
func (d *DecimalTreeReader) Value() interface{} {
	if !d.BaseTreeReader.IsPresent() {
		return nil
	}
	return d.nextVal
}

// Err returns the last error to have occurred.
func (d *DecimalTreeReader) Err() error {
	if d.err != nil {
		return d.err
	}
	if err := d.secondary.Err(); err != nil {
		return err
	}
	return d.BaseTreeReader.Err()
}
