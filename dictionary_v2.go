package orc

import (
	"cmp"
	"slices"
)

// DictionaryV2 is a data structure that holds a distinct set of string values.
type DictionaryV2 struct {
	values      []string
	valuesMap   map[string]int32
	uniqueBytes int64
}

// NewDictionaryV2 returns a new DictionaryV2.
func NewDictionaryV2() *DictionaryV2 {
	return &DictionaryV2{
		valuesMap: make(map[string]int32),
	}
}

func (d *DictionaryV2) add(value string) int32 {
	if idx, ok := d.valuesMap[value]; ok {
		return idx
	}
	idx := int32(len(d.values))
	d.valuesMap[value] = idx
	d.values = append(d.values, value)
	d.uniqueBytes += int64(len(value))
	return idx
}

// addBytes interns value without allocating when it is already present in the dictionary.
func (d *DictionaryV2) addBytes(value []byte) int32 {
	if idx, ok := d.valuesMap[string(value)]; ok {
		return idx
	}
	s := string(value)
	idx := int32(len(d.values))
	d.valuesMap[s] = idx
	d.values = append(d.values, s)
	d.uniqueBytes += int64(len(s))
	return idx
}

// prepare sorts the dictionary lexicographically and returns a remap table
// mapping each pre-sort insertion index to its sorted dictionary index.
func (d *DictionaryV2) prepare() []int32 {
	n := len(d.values)
	order := make([]int32, n)
	for i := range order {
		order[i] = int32(i)
	}
	slices.SortFunc(order, func(a, b int32) int {
		return cmp.Compare(d.values[a], d.values[b])
	})
	sorted := make([]string, n)
	remap := make([]int32, n)
	for newIdx, oldIdx := range order {
		s := d.values[oldIdx]
		sorted[newIdx] = s
		remap[oldIdx] = int32(newIdx)
		d.valuesMap[s] = int32(newIdx)
	}
	d.values = sorted
	return remap
}

func (d *DictionaryV2) get(value string) (int, bool) {
	if ind, ok := d.valuesMap[value]; ok {
		return int(ind), true
	}
	return -1, false
}

func (d *DictionaryV2) forEach(fn func(value string) error) error {
	for _, value := range d.values {
		err := fn(value)
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *DictionaryV2) reset() {
	clear(d.valuesMap)
	d.values = nil
	d.uniqueBytes = 0
}

func (d *DictionaryV2) size() int {
	return len(d.valuesMap)
}
