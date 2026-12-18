package metrics

import (
	"encoding/binary"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	labelKeyStackSize      = 1 << 8
	uvarintSingleByteLimit = 1 << 7
	decimalBase            = 10
)

type labeledSeries[T any] struct {
	values []string
	metric T
}

type labelMap[T any] struct {
	mx         sync.Mutex
	labelNames []string
	series     atomic.Pointer[map[string]labeledSeries[T]]
}

func newLabelMap[T any](labelNames []string) (labels labelMap[T]) {
	return labelMap[T]{
		labelNames: slices.Clone(labelNames),
	}
}

func (m *labelMap[T]) getOrCreate(values []string, factory func() T) (metric T, err error) {
	if len(values) != len(m.labelNames) {
		return metric, ErrLabelCount
	}

	if len(values) == 1 {
		return m.getOrCreateKey(values[0], values, factory), nil
	}

	var stackBuf [labelKeyStackSize]byte

	written, fits := encodeLabelKeyTo(stackBuf[:], values)
	if fits {
		return m.getOrCreateBuffered(stackBuf[:written], values, factory), nil
	}

	key := buildLabelKey(values)

	return m.getOrCreateKey(key, values, factory), nil
}

func (m *labelMap[T]) getOrCreateKey(key string, values []string, factory func() T) (metric T) {
	entriesPtr := m.series.Load()
	if entriesPtr != nil {
		entry, exists := (*entriesPtr)[key]
		if exists {
			return entry.metric
		}
	}

	return m.create(key, values, factory)
}

func (m *labelMap[T]) getOrCreateBuffered(keyBytes []byte, values []string, factory func() T) (metric T) {
	entriesPtr := m.series.Load()
	if entriesPtr != nil {
		entry, exists := (*entriesPtr)[string(keyBytes)]
		if exists {
			return entry.metric
		}
	}

	return m.create(string(keyBytes), values, factory)
}

func (m *labelMap[T]) create(key string, values []string, factory func() T) (metric T) {
	m.mx.Lock()
	defer m.mx.Unlock()

	oldPtr := m.series.Load()
	if oldPtr != nil {
		entry, exists := (*oldPtr)[key]
		if exists {
			return entry.metric
		}
	}

	nextLen := 1
	if oldPtr != nil {
		nextLen = len(*oldPtr) + 1
	}

	next := make(map[string]labeledSeries[T], nextLen)
	if oldPtr != nil {
		maps.Copy(next, *oldPtr)
	}

	metric = factory()
	next[key] = labeledSeries[T]{
		values: slices.Clone(values),
		metric: metric,
	}

	m.series.Store(&next)

	return metric
}

func (m *labelMap[T]) snapshot() (entries []labeledSeries[T]) {
	entriesPtr := m.series.Load()
	if entriesPtr == nil || len(*entriesPtr) == 0 {
		return nil
	}

	entries = make([]labeledSeries[T], 0, len(*entriesPtr))
	for _, entry := range *entriesPtr {
		entries = append(entries, entry)
	}

	slices.SortFunc(entries, func(left, right labeledSeries[T]) int {
		return slices.Compare(left.values, right.values)
	})

	return entries
}

func encodeLabelKeyTo(dst []byte, values []string) (written int, fits bool) {
	var varintBuf [binary.MaxVarintLen64]byte

	for _, val := range values {
		valLen := len(val)
		if valLen < uvarintSingleByteLimit {
			if written+1+valLen > len(dst) {
				return 0, false
			}

			dst[written] = byte(valLen)

			written += 1 + copy(dst[written+1:], val)

			continue
		}

		prefixLen := binary.PutUvarint(varintBuf[:], uint64(valLen))
		if written+prefixLen+valLen > len(dst) {
			return 0, false
		}

		written += copy(dst[written:], varintBuf[:prefixLen])
		written += copy(dst[written:], val)
	}

	return written, true
}

func buildLabelKey(values []string) (key string) {
	var builder strings.Builder

	totalLen := 0
	for _, val := range values {
		totalLen += len(val) + 2
	}

	builder.Grow(totalLen)

	var varintBuf [binary.MaxVarintLen64]byte

	for _, val := range values {
		prefixLen := binary.PutUvarint(varintBuf[:], uint64(len(val)))
		builder.Write(varintBuf[:prefixLen])
		builder.WriteString(val)
	}

	return builder.String()
}
