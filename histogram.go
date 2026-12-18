package metrics

import (
	"math"
	"slices"
	"strconv"
	"sync/atomic"
)

func DefaultDurationBuckets() (buckets []float64) {
	return []float64{
		0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
	}
}

type HistogramVec = Vec[*Histogram]

type Histogram struct {
	bounds  []float64
	buckets []atomic.Uint64
	sum     atomicFloat
}

func newHistogram(bounds []float64) (histogram *Histogram) {
	return &Histogram{
		bounds:  bounds,
		buckets: make([]atomic.Uint64, len(bounds)+1),
	}
}

func newHistogramVec(name, help string, buckets []float64) (vec *HistogramVec) {
	bounds := slices.Clone(buckets)

	return &HistogramVec{
		spec:      familySpec{name: name, help: help, metricType: metricTypeHistogram, bounds: bounds},
		newSeries: func() (histogram *Histogram) { return newHistogram(bounds) },
	}
}

func (h *Histogram) Observe(value float64) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}

	idx := findBucketIndex(h.bounds, value)
	if idx < len(h.buckets) {
		h.buckets[idx].Add(1)
		h.sum.add(value)
	}
}

func findBucketIndex(bounds []float64, value float64) (idx int) {
	low := 0
	high := len(bounds)

	for low < high {
		mid := int(uint(low+high) >> 1)
		if bounds[mid] < value {
			low = mid + 1

			continue
		}

		high = mid
	}

	return low
}

func (h *Histogram) appendSamples(dst []byte, name string, labelNames, labelValues []string) (buf []byte) {
	buf = dst

	var totalCount uint64

	for idx := range h.buckets {
		bound := math.Inf(1)

		if idx < len(h.bounds) {
			bound = h.bounds[idx]
		}

		totalCount += h.buckets[idx].Load()

		buf = appendBucketName(buf, name, labelNames, labelValues, bound)
		buf = strconv.AppendUint(buf, totalCount, decimalBase)
		buf = append(buf, '\n')
	}

	buf = appendSampleName(buf, name, sumSuffix, labelNames, labelValues)
	buf = strconv.AppendFloat(buf, h.sum.load(), 'g', -1, floatBitSize)
	buf = append(buf, '\n')

	buf = appendSampleName(buf, name, countSuffix, labelNames, labelValues)
	buf = strconv.AppendUint(buf, totalCount, decimalBase)
	buf = append(buf, '\n')

	return buf
}
