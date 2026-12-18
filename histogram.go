package metrics

import (
	"math"
	"strconv"
	"sync/atomic"
)

func DefaultDurationBuckets() (buckets []float64) {
	return []float64{
		0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
	}
}

type Histogram struct {
	bounds  []float64
	buckets []atomic.Uint64
	count   atomic.Uint64
	sumBits atomic.Uint64
}

func newHistogram(bounds []float64) (hist *Histogram) {
	return &Histogram{
		bounds:  bounds,
		buckets: make([]atomic.Uint64, len(bounds)),
	}
}

func (h *Histogram) Observe(value float64) {
	if math.IsNaN(value) {
		return
	}

	idx := findBucketIndex(h.bounds, value)
	if idx < len(h.buckets) {
		h.buckets[idx].Add(1)
	}

	h.count.Add(1)
	h.addSum(value)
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

func (h *Histogram) addSum(value float64) {
	for {
		oldBits := h.sumBits.Load()
		newBits := math.Float64bits(math.Float64frombits(oldBits) + value)

		if h.sumBits.CompareAndSwap(oldBits, newBits) {
			return
		}
	}
}

func (h *Histogram) appendSeries(src []byte, name string, labelNames, labelValues []string) (buf []byte) {
	buf = src

	var cumulative uint64

	for idx, bound := range h.bounds {
		cumulative += h.buckets[idx].Load()

		buf = append(buf, name...)
		buf = append(buf, "_bucket"...)
		buf = appendBucketLabels(buf, labelNames, labelValues, bound)
		buf = append(buf, ' ')
		buf = strconv.AppendUint(buf, cumulative, decimalBase)
		buf = append(buf, '\n')
	}

	totalCount := max(h.count.Load(), cumulative)

	buf = append(buf, name...)
	buf = append(buf, "_bucket"...)
	buf = appendInfBucketLabels(buf, labelNames, labelValues)
	buf = append(buf, ' ')
	buf = strconv.AppendUint(buf, totalCount, decimalBase)
	buf = append(buf, '\n')

	buf = append(buf, name...)
	buf = append(buf, "_sum"...)
	buf = appendOptionalLabels(buf, labelNames, labelValues)
	buf = append(buf, ' ')
	buf = strconv.AppendFloat(buf, math.Float64frombits(h.sumBits.Load()), 'g', -1, floatBitSize)
	buf = append(buf, '\n')

	buf = append(buf, name...)
	buf = append(buf, "_count"...)
	buf = appendOptionalLabels(buf, labelNames, labelValues)
	buf = append(buf, ' ')
	buf = strconv.AppendUint(buf, totalCount, decimalBase)
	buf = append(buf, '\n')

	return buf
}

type histogramFamily struct {
	name      string
	help      string
	histogram *Histogram
}

func (f *histogramFamily) metricName() (name string) {
	return f.name
}

func (f *histogramFamily) appendPrometheus(src []byte) (buf []byte) {
	buf = appendHeader(src, f.name, f.help, metricTypeHistogram)
	buf = f.histogram.appendSeries(buf, f.name, nil, nil)

	return buf
}

type HistogramVec struct {
	name   string
	help   string
	bounds []float64
	labels labelMap[*Histogram]
}

func (v *HistogramVec) With(values ...string) (histogram *Histogram, err error) {
	histogram, err = v.labels.getOrCreate(values, v.newSeries)

	return histogram, err
}

func (v *HistogramVec) newSeries() (hist *Histogram) {
	return newHistogram(v.bounds)
}

func (v *HistogramVec) metricName() (name string) {
	return v.name
}

func (v *HistogramVec) appendPrometheus(src []byte) (buf []byte) {
	entries := v.labels.snapshot()
	if len(entries) == 0 {
		return src
	}

	buf = appendHeader(src, v.name, v.help, metricTypeHistogram)

	for _, entry := range entries {
		buf = entry.metric.appendSeries(buf, v.name, v.labels.labelNames, entry.values)
	}

	return buf
}
