package metrics

import (
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"sync"
	"unsafe"
)

const labelKeyStackSize = 1 << 8

type sampler interface {
	appendSamples(dst []byte, name string, labelNames, labelValues []string) (buf []byte)
}

type labeledSeries[T sampler] struct {
	values []string
	metric T
}

type Vec[T sampler] struct {
	spec       familySpec
	labelNames []string
	newSeries  func() T
	entries    sync.Map
}

func (v *Vec[T]) With(values ...string) (metric T, err error) {
	if len(values) != len(v.labelNames) {
		return metric, errors.Join(MetricError{Metric: v.spec.name}, ErrLabelCount)
	}

	var stackBuf [labelKeyStackSize]byte

	key := encodeLabelKey(stackBuf[:0], values)

	entry, exists := v.entries.Load(key)
	if exists {
		return entry.(*labeledSeries[T]).metric, nil
	}

	return v.create(strings.Clone(key), values)
}

func (v *Vec[T]) Delete(values ...string) (isDeleted bool, err error) {
	if len(values) != len(v.labelNames) {
		return false, errors.Join(MetricError{Metric: v.spec.name}, ErrLabelCount)
	}

	var stackBuf [labelKeyStackSize]byte

	_, isDeleted = v.entries.LoadAndDelete(encodeLabelKey(stackBuf[:0], values))

	return isDeleted, nil
}

func (v *Vec[T]) DeleteByLabel(labelName, value string) (deletedCount int, err error) {
	idx := slices.Index(v.labelNames, labelName)
	if idx < 0 {
		return 0, errors.Join(MetricError{Metric: v.spec.name, Label: labelName}, ErrInvalidLabel)
	}

	v.entries.Range(func(key, entry any) (isContinued bool) {
		if entry.(*labeledSeries[T]).values[idx] == value {
			_, isDeleted := v.entries.LoadAndDelete(key)
			if isDeleted {
				deletedCount++
			}
		}

		return true
	})

	return deletedCount, nil
}

func (v *Vec[T]) create(ownedKey string, values []string) (metric T, err error) {
	ownedValues := make([]string, len(values))

	for idx, value := range values {
		if hasInvalidUTF8(value) {
			return metric, errors.Join(MetricError{Metric: v.spec.name, Label: v.labelNames[idx]}, ErrInvalidLabelValue)
		}

		ownedValues[idx] = strings.Clone(value)
	}

	created := &labeledSeries[T]{values: ownedValues, metric: v.newSeries()}

	entry, isLoaded := v.entries.LoadOrStore(ownedKey, created)
	if isLoaded {
		return entry.(*labeledSeries[T]).metric, nil
	}

	return created.metric, nil
}

func (v *Vec[T]) appendFamily(dst []byte) (buf []byte) {
	entries := v.snapshotEntries()
	if len(entries) == 0 {
		return dst
	}

	buf = appendHeader(dst, v.spec)

	for _, entry := range entries {
		buf = entry.metric.appendSamples(buf, v.spec.name, v.labelNames, entry.values)
	}

	return buf
}

func (v *Vec[T]) validateGrouping(grouping map[string]string) (err error) {
	for _, label := range v.labelNames {
		_, exists := grouping[label]
		if exists {
			return errors.Join(MetricError{Metric: v.spec.name, Label: label}, ErrPushLabelConflict)
		}
	}

	return nil
}

func (v *Vec[T]) snapshotEntries() (entries []*labeledSeries[T]) {
	v.entries.Range(func(_, entry any) (isContinued bool) {
		entries = append(entries, entry.(*labeledSeries[T]))

		return true
	})

	slices.SortFunc(entries, func(left, right *labeledSeries[T]) (order int) {
		return slices.Compare(left.values, right.values)
	})

	return entries
}

func encodeLabelKey(dst []byte, values []string) (key string) {
	if len(values) == 1 {
		return values[0]
	}

	for _, value := range values {
		dst = binary.AppendUvarint(dst, uint64(len(value)))
		dst = append(dst, value...)
	}

	return unsafe.String(unsafe.SliceData(dst), len(dst))
}
