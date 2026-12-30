package orc

import (
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"time"
)

// ColumnData holds one top-level column's values for a batch passed to Writer.WriteBatch.
// Populate the slice matching the column's ORC type:
//   - tinyint: Ints (truncated via int8 cast without range checking)
//   - smallint, int, bigint: Ints (smallint and int are range-checked)
//   - float, double: Floats (cast to float32 for float)
//   - boolean: Bools
//   - string, char, varchar: StrBytes + StrOffsets (len == numRows+1, zero-alloc in DIRECT_V2 mode),
//     or Strings
//   - binary: Bytes
//   - date, timestamp: Times
//   - decimal: Decimals
//   - complex types (list, map, struct, union): Values
//
// Valid is optional; when non-empty, len(Valid) must be >= numRows and Valid[i]==false marks row i as null.
type ColumnData struct {
	Valid      []bool
	Ints       []int64
	Floats     []float64
	Bools      []bool
	Strings    []string
	StrBytes   []byte
	StrOffsets []int32
	Bytes      [][]byte
	Times      []time.Time
	Decimals   []Decimal
	Values     []interface{}
}

// WriteBatch writes numRows of columnar data without per-row interface{} boxing
// or per-row mutex acquisition. Callers may reuse or overwrite all slices
// (including StrBytes and Bytes) immediately after WriteBatch returns.
func (w *Writer) WriteBatch(numRows int, cols []ColumnData) error {
	if numRows < 0 {
		return fmt.Errorf("negative numRows: %d", numRows)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errWriterClosed
	}
	if numRows == 0 {
		return nil
	}
	root, ok := w.treeWriter.(*StructTreeWriter)
	if !ok {
		return fmt.Errorf("WriteBatch requires a struct root schema, got %T", w.treeWriter)
	}
	if len(cols) != len(root.children) {
		return fmt.Errorf("wrong number of columns, expected: %d, got: %d", len(root.children), len(cols))
	}

	// Validate all columns upfront so a failed batch never leaves the writer
	// partially mutated or column-misaligned.
	for colIdx, child := range root.children {
		if err := validateColumnBatch(child, numRows, &cols[colIdx]); err != nil {
			return fmt.Errorf("column %d: %w", colIdx, err)
		}
	}

	// Update root struct present stream and stats for all rows in this batch.
	type presentRecorder interface {
		recordPresent(bool)
	}
	rootStat, okStat := root.statistics.(presentRecorder)
	var rootCurStat presentRecorder
	var okCurStat bool
	if root.currentStatistics != nil {
		rootCurStat, okCurStat = root.currentStatistics.(presentRecorder)
	}
	for i := 0; i < numRows; i++ {
		if okStat {
			rootStat.recordPresent(true)
		} else {
			root.statistics.Add(true)
		}
		if root.currentStatistics != nil {
			if okCurStat {
				rootCurStat.recordPresent(true)
			} else {
				root.currentStatistics.Add(true)
			}
		}
		if err := root.writePresent(false); err != nil {
			return err
		}
	}

	for colIdx, child := range root.children {
		if err := writeColumnBatch(child, numRows, &cols[colIdx]); err != nil {
			return fmt.Errorf("column %d: %w", colIdx, err)
		}
	}

	w.stripeRows += uint64(numRows)
	w.totalRows += uint64(numRows)
	if w.treeWriters.size() >= w.stripeTargetSize || int64(w.stripeRows) >= w.stripeTargetRowCount {
		return w.writeStripe()
	}
	return nil
}

func validateColumnBatch(tw TreeWriter, numRows int, col *ColumnData) error {
	if len(col.Valid) > 0 && len(col.Valid) < numRows {
		return fmt.Errorf("Valid slice length %d < numRows %d", len(col.Valid), numRows)
	}
	switch w := tw.(type) {
	case *IntegerTreeWriter:
		if len(col.Ints) < numRows {
			return fmt.Errorf("Ints slice length %d < numRows %d", len(col.Ints), numRows)
		}
		switch w.category {
		case CategoryShort:
			for row := 0; row < numRows; row++ {
				if isNullAt(col.Valid, row) {
					continue
				}
				if v := col.Ints[row]; v < math.MinInt16 || v > math.MaxInt16 {
					return fmt.Errorf("value %d out of range for smallint column at row %d", v, row)
				}
			}
		case CategoryInt:
			for row := 0; row < numRows; row++ {
				if isNullAt(col.Valid, row) {
					continue
				}
				if v := col.Ints[row]; v < math.MinInt32 || v > math.MaxInt32 {
					return fmt.Errorf("value %d out of range for int column at row %d", v, row)
				}
			}
		}
	case *ByteTreeWriter:
		if len(col.Ints) < numRows {
			return fmt.Errorf("Ints slice length %d < numRows %d", len(col.Ints), numRows)
		}
	case *FloatTreeWriter:
		if len(col.Floats) < numRows {
			return fmt.Errorf("Floats slice length %d < numRows %d", len(col.Floats), numRows)
		}
	case *BooleanTreeWriter:
		if len(col.Bools) < numRows {
			return fmt.Errorf("Bools slice length %d < numRows %d", len(col.Bools), numRows)
		}
	case *StringTreeWriter:
		if len(col.StrOffsets) >= numRows+1 {
			dataLen := len(col.StrBytes)
			offs := col.StrOffsets
			for row := 0; row < numRows; row++ {
				if isNullAt(col.Valid, row) {
					continue
				}
				start, end := int(offs[row]), int(offs[row+1])
				if start < 0 || end < start || end > dataLen {
					return fmt.Errorf("invalid string offsets [%d:%d] for buffer len %d at row %d", start, end, dataLen, row)
				}
				if err := w.validateBytesLength(col.StrBytes[start:end]); err != nil {
					return fmt.Errorf("row %d: %w", row, err)
				}
			}
			return nil
		}
		if len(col.Strings) < numRows {
			return fmt.Errorf("string column requires either StrOffsets (len >= %d) or Strings (len >= %d)", numRows+1, numRows)
		}
		if w.maxLength > 0 {
			for row := 0; row < numRows; row++ {
				if isNullAt(col.Valid, row) {
					continue
				}
				if err := w.validateStringLength(col.Strings[row]); err != nil {
					return fmt.Errorf("row %d: %w", row, err)
				}
			}
		}
	case *BinaryTreeWriter:
		if len(col.StrOffsets) >= numRows+1 {
			dataLen := len(col.StrBytes)
			offs := col.StrOffsets
			for row := 0; row < numRows; row++ {
				if isNullAt(col.Valid, row) {
					continue
				}
				start, end := int(offs[row]), int(offs[row+1])
				if start < 0 || end < start || end > dataLen {
					return fmt.Errorf("invalid binary offsets [%d:%d] for buffer len %d at row %d", start, end, dataLen, row)
				}
			}
			return nil
		}
		if len(col.Bytes) < numRows {
			return fmt.Errorf("Bytes slice length %d < numRows %d", len(col.Bytes), numRows)
		}
	case *TimestampTreeWriter, *DateTreeWriter:
		if len(col.Times) < numRows {
			return fmt.Errorf("Times slice length %d < numRows %d", len(col.Times), numRows)
		}
	case *DecimalTreeWriter:
		if len(col.Decimals) < numRows {
			return fmt.Errorf("Decimals slice length %d < numRows %d", len(col.Decimals), numRows)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				continue
			}
			if err := w.validateDecimal(col.Decimals[row]); err != nil {
				return err
			}
		}
	default:
		if len(col.Values) < numRows {
			return fmt.Errorf("Values slice length %d < numRows %d for %T", len(col.Values), numRows, tw)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				continue
			}
			if err := validateTreeWriterValue(tw, col.Values[row]); err != nil {
				return fmt.Errorf("row %d: %w", row, err)
			}
		}
	}
	return nil
}

func validateTreeWriterValue(tw TreeWriter, value interface{}) error {
	if value == nil {
		return nil
	}
	switch w := tw.(type) {
	case *IntegerTreeWriter:
		var val int64
		switch t := value.(type) {
		case int8:
			val = int64(t)
		case int16:
			val = int64(t)
		case int32:
			val = int64(t)
		case int64:
			val = t
		case int:
			val = int64(t)
		default:
			return fmt.Errorf("cannot write %T to integer column type", t)
		}
		switch w.category {
		case CategoryShort:
			if val < math.MinInt16 || val > math.MaxInt16 {
				return fmt.Errorf("value %d out of range for smallint column", val)
			}
		case CategoryInt:
			if val < math.MinInt32 || val > math.MaxInt32 {
				return fmt.Errorf("value %d out of range for int column", val)
			}
		}
	case *ByteTreeWriter:
		switch value.(type) {
		case byte, int8:
		default:
			return fmt.Errorf("expected byte, int8 or nil value, received: %T", value)
		}
	case *BooleanTreeWriter:
		if _, ok := value.(bool); !ok {
			return fmt.Errorf("expected bool or nil value, received %T", value)
		}
	case *FloatTreeWriter:
		if w.bytesPerValue == 8 {
			switch value.(type) {
			case float64, Double:
			default:
				return fmt.Errorf("expected float64 value, received: %T", value)
			}
		} else {
			switch value.(type) {
			case float32, Float:
			default:
				return fmt.Errorf("expected float32 value, received: %T", value)
			}
		}
	case *StringTreeWriter:
		str, ok := value.(string)
		if !ok {
			return fmt.Errorf("expected string value, received: %T", value)
		}
		if err := w.validateStringLength(str); err != nil {
			return err
		}
	case *BinaryTreeWriter:
		if _, ok := value.([]byte); !ok {
			return fmt.Errorf("expected []byte or nil value, received: %T", value)
		}
	case *TimestampTreeWriter:
		if _, ok := value.(time.Time); !ok {
			return fmt.Errorf("cannot write %T to Timestamp column type", value)
		}
	case *DateTreeWriter:
		switch value.(type) {
		case time.Time, Date:
		default:
			return fmt.Errorf("cannot write %T to Date column type", value)
		}
	case *DecimalTreeWriter:
		switch v := value.(type) {
		case Decimal:
			return w.validateDecimal(v)
		case *Decimal:
			if v == nil {
				return nil
			}
			return w.validateDecimal(*v)
		default:
			return fmt.Errorf("expected Decimal, *Decimal or nil value, received: %T", value)
		}
	case *ListTreeWriter:
		if reflect.TypeOf(value).Kind() != reflect.Slice {
			return fmt.Errorf("expected slice, received: %T", value)
		}
		s := reflect.ValueOf(value)
		for i := 0; i < s.Len(); i++ {
			if err := validateTreeWriterValue(w.child, s.Index(i).Interface()); err != nil {
				return err
			}
		}
	case *MapTreeWriter:
		if entries, ok := value.([]MapEntry); ok {
			for _, entry := range entries {
				if err := validateTreeWriterValue(w.keys, entry.Key); err != nil {
					return err
				}
				if err := validateTreeWriterValue(w.values, entry.Value); err != nil {
					return err
				}
			}
			return nil
		}
		if reflect.TypeOf(value).Kind() != reflect.Map {
			return fmt.Errorf("received type: %T not compatible with map column type", value)
		}
		mm := reflect.ValueOf(value)
		for _, k := range mm.MapKeys() {
			if err := validateTreeWriterValue(w.keys, k.Interface()); err != nil {
				return err
			}
			if err := validateTreeWriterValue(w.values, mm.MapIndex(k).Interface()); err != nil {
				return err
			}
		}
	case *StructTreeWriter:
		var values []interface{}
		switch v := value.(type) {
		case []interface{}:
			values = v
		case Struct:
			var err error
			values, err = w.structValues(v)
			if err != nil {
				return err
			}
		case map[string]interface{}:
			var err error
			values, err = w.structValues(v)
			if err != nil {
				return err
			}
		default:
			return fmt.Errorf("wrong type for struct column, expected []interface{}, Struct or map[string]interface{}, got: %T", value)
		}
		if len(values) != len(w.children) {
			return fmt.Errorf("wrong number of values, expected: %v, got: %v", len(w.children), len(values))
		}
		for i, child := range w.children {
			if err := validateTreeWriterValue(child, values[i]); err != nil {
				return err
			}
		}
	case *UnionTreeWriter:
		var u UnionValue
		switch v := value.(type) {
		case UnionValue:
			u = v
		case *UnionValue:
			if v == nil {
				return nil
			}
			u = *v
		default:
			return fmt.Errorf("cannot write %T to unionvalue column type", value)
		}
		if u.Tag < 0 || u.Tag >= len(w.children) {
			return fmt.Errorf("invalid tag: %v", u.Tag)
		}
		return validateTreeWriterValue(w.children[u.Tag], u.Value)
	}
	return nil
}

func isNullAt(valid []bool, row int) bool {
	return len(valid) > 0 && !valid[row]
}

func writeColumnBatch(tw TreeWriter, numRows int, col *ColumnData) error {
	if len(col.Valid) > 0 && len(col.Valid) < numRows {
		return fmt.Errorf("Valid slice length %d < numRows %d", len(col.Valid), numRows)
	}
	switch w := tw.(type) {
	case *IntegerTreeWriter:
		if len(col.Ints) < numRows {
			return fmt.Errorf("Ints slice length %d < numRows %d", len(col.Ints), numRows)
		}
		stat, isIntStat := w.statistics.(*IntegerStatistics)
		var curStat *IntegerStatistics
		var isCurIntStat bool
		if w.currentStatistics != nil {
			curStat, isCurIntStat = w.currentStatistics.(*IntegerStatistics)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := w.recordNull(); err != nil {
					return err
				}
				continue
			}
			v := col.Ints[row]
			if isIntStat {
				stat.AddInt64(v)
			} else {
				w.statistics.Add(v)
			}
			if w.currentStatistics != nil {
				if isCurIntStat {
					curStat.AddInt64(v)
				} else {
					w.currentStatistics.Add(v)
				}
			}
			if err := w.writePresent(false); err != nil {
				return err
			}
			if err := w.WriteInt(v); err != nil {
				return err
			}
		}
		return nil

	case *ByteTreeWriter:
		if len(col.Ints) < numRows {
			return fmt.Errorf("Ints slice length %d < numRows %d", len(col.Ints), numRows)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := w.Write(nil); err != nil {
					return err
				}
				continue
			}
			if err := w.Write(int8(col.Ints[row])); err != nil {
				return err
			}
		}
		return nil

	case *FloatTreeWriter:
		if len(col.Floats) < numRows {
			return fmt.Errorf("Floats slice length %d < numRows %d", len(col.Floats), numRows)
		}
		stat, isDoubleStat := w.statistics.(*DoubleStatistics)
		var curStat *DoubleStatistics
		var isCurDoubleStat bool
		if w.currentStatistics != nil {
			curStat, isCurDoubleStat = w.currentStatistics.(*DoubleStatistics)
		}
		if w.bytesPerValue == 8 {
			byt := w.buf[:8]
			for row := 0; row < numRows; row++ {
				if isNullAt(col.Valid, row) {
					if err := w.recordNull(); err != nil {
						return err
					}
					continue
				}
				v := col.Floats[row]
				if isDoubleStat {
					stat.AddFloat64(v)
				} else {
					w.statistics.Add(v)
				}
				if w.currentStatistics != nil {
					if isCurDoubleStat {
						curStat.AddFloat64(v)
					} else {
						w.currentStatistics.Add(v)
					}
				}
				if err := w.writePresent(false); err != nil {
					return err
				}
				binary.LittleEndian.PutUint64(byt, math.Float64bits(v))
				if _, err := w.BufferedWriter.Write(byt); err != nil {
					return err
				}
			}
			return nil
		}
		byt := w.buf[:4]
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := w.recordNull(); err != nil {
					return err
				}
				continue
			}
			v := float32(col.Floats[row])
			if isDoubleStat {
				stat.AddFloat64(float64(v))
			} else {
				w.statistics.Add(v)
			}
			if w.currentStatistics != nil {
				if isCurDoubleStat {
					curStat.AddFloat64(float64(v))
				} else {
					w.currentStatistics.Add(v)
				}
			}
			if err := w.writePresent(false); err != nil {
				return err
			}
			binary.LittleEndian.PutUint32(byt, math.Float32bits(v))
			if _, err := w.BufferedWriter.Write(byt); err != nil {
				return err
			}
		}
		return nil

	case *BooleanTreeWriter:
		if len(col.Bools) < numRows {
			return fmt.Errorf("Bools slice length %d < numRows %d", len(col.Bools), numRows)
		}
		stat, isBoolStat := w.statistics.(*BucketStatistics)
		var curStat *BucketStatistics
		var isCurBoolStat bool
		if w.currentStatistics != nil {
			curStat, isCurBoolStat = w.currentStatistics.(*BucketStatistics)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := w.recordNull(); err != nil {
					return err
				}
				continue
			}
			v := col.Bools[row]
			if isBoolStat {
				stat.AddBool(v)
			} else {
				w.statistics.Add(v)
			}
			if w.currentStatistics != nil {
				if isCurBoolStat {
					curStat.AddBool(v)
				} else {
					w.currentStatistics.Add(v)
				}
			}
			if err := w.writePresent(false); err != nil {
				return err
			}
			if err := w.BooleanWriter.WriteBool(v); err != nil {
				return err
			}
		}
		return nil

	case *StringTreeWriter:
		if len(col.StrOffsets) >= numRows+1 {
			data := col.StrBytes
			offs := col.StrOffsets
			for row := 0; row < numRows; row++ {
				if isNullAt(col.Valid, row) {
					if err := w.recordNull(); err != nil {
						return err
					}
					continue
				}
				start, end := int(offs[row]), int(offs[row+1])
				if start < 0 || end < start || end > len(data) {
					return fmt.Errorf("invalid string offsets [%d:%d] for buffer len %d at row %d", start, end, len(data), row)
				}
				if err := w.WriteBytesValue(data[start:end]); err != nil {
					return err
				}
			}
			return nil
		}
		if len(col.Strings) < numRows {
			return fmt.Errorf("string column requires either StrOffsets (len >= %d) or Strings (len >= %d)", numRows+1, numRows)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := w.recordNull(); err != nil {
					return err
				}
				continue
			}
			if err := w.Write(col.Strings[row]); err != nil {
				return err
			}
		}
		return nil

	case *BinaryTreeWriter:
		if len(col.StrOffsets) >= numRows+1 {
			data := col.StrBytes
			offs := col.StrOffsets
			for row := 0; row < numRows; row++ {
				if isNullAt(col.Valid, row) {
					if err := w.recordNull(); err != nil {
						return err
					}
					continue
				}
				start, end := int(offs[row]), int(offs[row+1])
				if start < 0 || end < start || end > len(data) {
					return fmt.Errorf("invalid binary offsets [%d:%d] for buffer len %d at row %d", start, end, len(data), row)
				}
				b := data[start:end]
				if err := w.Write(b); err != nil {
					return err
				}
			}
			return nil
		}
		if len(col.Bytes) < numRows {
			return fmt.Errorf("Bytes slice length %d < numRows %d", len(col.Bytes), numRows)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := w.recordNull(); err != nil {
					return err
				}
				continue
			}
			if err := w.Write(col.Bytes[row]); err != nil {
				return err
			}
		}
		return nil

	case *TimestampTreeWriter:
		if len(col.Times) < numRows {
			return fmt.Errorf("Times slice length %d < numRows %d", len(col.Times), numRows)
		}
		stat, isTsStat := w.statistics.(*TimestampStatistics)
		var curStat *TimestampStatistics
		var isCurTsStat bool
		if w.currentStatistics != nil {
			curStat, isCurTsStat = w.currentStatistics.(*TimestampStatistics)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := w.recordNull(); err != nil {
					return err
				}
				continue
			}
			t := col.Times[row]
			if isTsStat {
				stat.AddTime(t)
			} else {
				w.statistics.Add(t)
			}
			if w.currentStatistics != nil {
				if isCurTsStat {
					curStat.AddTime(t)
				} else {
					w.currentStatistics.Add(t)
				}
			}
			if err := w.writePresent(false); err != nil {
				return err
			}
			if err := w.WriteTimestamp(t); err != nil {
				return err
			}
		}
		return nil

	case *DateTreeWriter:
		if len(col.Times) < numRows {
			return fmt.Errorf("Times slice length %d < numRows %d", len(col.Times), numRows)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := w.recordNull(); err != nil {
					return err
				}
				continue
			}
			t := col.Times[row]
			if err := w.BaseTreeWriter.Write(t); err != nil {
				return err
			}
			if err := w.WriteDate(t); err != nil {
				return err
			}
		}
		return nil

	case *DecimalTreeWriter:
		if len(col.Decimals) < numRows {
			return fmt.Errorf("Decimals slice length %d < numRows %d", len(col.Decimals), numRows)
		}
		stat, isDecStat := w.statistics.(*DecimalStatistics)
		var curStat *DecimalStatistics
		var isCurDecStat bool
		if w.currentStatistics != nil {
			curStat, isCurDecStat = w.currentStatistics.(*DecimalStatistics)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := w.recordNull(); err != nil {
					return err
				}
				continue
			}
			d := col.Decimals[row]
			if isDecStat {
				stat.AddDecimal(d)
			} else {
				w.statistics.Add(d)
			}
			if w.currentStatistics != nil {
				if isCurDecStat {
					curStat.AddDecimal(d)
				} else {
					w.currentStatistics.Add(d)
				}
			}
			if err := w.writePresent(false); err != nil {
				return err
			}
			if err := w.writeDecimalUnchecked(d); err != nil {
				return err
			}
		}
		return nil

	default:
		if len(col.Values) < numRows {
			return fmt.Errorf("Values slice length %d < numRows %d for %T", len(col.Values), numRows, tw)
		}
		for row := 0; row < numRows; row++ {
			if isNullAt(col.Valid, row) {
				if err := tw.Write(nil); err != nil {
					return err
				}
				continue
			}
			if err := tw.Write(col.Values[row]); err != nil {
				return err
			}
		}
		return nil
	}
}
