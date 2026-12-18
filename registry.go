package metrics

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"sync"
)

const reservedLabelPrefix = "__"

type metricFamily interface {
	metricName() string
	appendPrometheus(src []byte) (buf []byte)
}

type Registry struct {
	mx       sync.RWMutex
	families map[string]metricFamily
	reserved map[string]struct{}
	bufPool  sync.Pool
}

func NewRegistry() (reg *Registry) {
	return &Registry{
		families: make(map[string]metricFamily),
		reserved: make(map[string]struct{}),
	}
}

func (r *Registry) NewCounter(name, help string) (counter *Counter, err error) {
	err = validateMetricName(name)
	if err != nil {
		return nil, err
	}

	counter = &Counter{}

	err = r.register(name, &counterFamily{
		name:    name,
		help:    help,
		counter: counter,
	}, name)
	if err != nil {
		return nil, err
	}

	return counter, nil
}

func (r *Registry) NewCounterVec(name, help string, labelNames ...string) (vec *CounterVec, err error) {
	err = validateVectorMetric(name, labelNames)
	if err != nil {
		return nil, err
	}

	vec = &CounterVec{
		name:   name,
		help:   help,
		labels: newLabelMap[*Counter](labelNames),
	}

	err = r.register(name, vec, name)
	if err != nil {
		return nil, err
	}

	return vec, nil
}

func (r *Registry) NewGauge(name, help string) (gauge *Gauge, err error) {
	err = validateMetricName(name)
	if err != nil {
		return nil, err
	}

	gauge = &Gauge{}

	err = r.register(name, &gaugeFamily{
		name:  name,
		help:  help,
		gauge: gauge,
	}, name)
	if err != nil {
		return nil, err
	}

	return gauge, nil
}

func (r *Registry) NewGaugeVec(name, help string, labelNames ...string) (vec *GaugeVec, err error) {
	err = validateVectorMetric(name, labelNames)
	if err != nil {
		return nil, err
	}

	vec = &GaugeVec{
		name:   name,
		help:   help,
		labels: newLabelMap[*Gauge](labelNames),
	}

	err = r.register(name, vec, name)
	if err != nil {
		return nil, err
	}

	return vec, nil
}

func (r *Registry) NewHistogram(name, help string, buckets []float64) (histogram *Histogram, err error) {
	err = validateHistogramMetric(name, buckets)
	if err != nil {
		return nil, err
	}

	histogram = newHistogram(slices.Clone(buckets))

	err = r.register(name, &histogramFamily{
		name:      name,
		help:      help,
		histogram: histogram,
	}, histogramSeriesNames(name)...)
	if err != nil {
		return nil, err
	}

	return histogram, nil
}

func (r *Registry) NewHistogramVec(
	name, help string,
	buckets []float64,
	labelNames ...string,
) (vec *HistogramVec, err error) {
	err = validateHistogramVecMetric(name, buckets, labelNames)
	if err != nil {
		return nil, err
	}

	vec = &HistogramVec{
		name:   name,
		help:   help,
		bounds: slices.Clone(buckets),
		labels: newLabelMap[*Histogram](labelNames),
	}

	err = r.register(name, vec, histogramSeriesNames(name)...)
	if err != nil {
		return nil, err
	}

	return vec, nil
}

func (r *Registry) register(name string, family metricFamily, seriesNames ...string) (err error) {
	r.mx.Lock()
	defer r.mx.Unlock()

	if r.families == nil {
		r.families = make(map[string]metricFamily)
	}

	if r.reserved == nil {
		r.reserved = make(map[string]struct{})
	}

	for _, seriesName := range seriesNames {
		_, exists := r.reserved[seriesName]
		if exists {
			return ErrDuplicateMetric
		}
	}

	for _, seriesName := range seriesNames {
		r.reserved[seriesName] = struct{}{}
	}

	r.families[name] = family

	return nil
}

func (r *Registry) snapshotFamilies() (families []metricFamily) {
	r.mx.RLock()
	defer r.mx.RUnlock()

	if len(r.families) == 0 {
		return nil
	}

	families = make([]metricFamily, 0, len(r.families))
	for _, family := range r.families {
		families = append(families, family)
	}

	slices.SortFunc(families, func(left, right metricFamily) int {
		return cmp.Compare(left.metricName(), right.metricName())
	})

	return families
}

func histogramSeriesNames(name string) (names []string) {
	return []string{
		name,
		name + "_bucket",
		name + "_sum",
		name + "_count",
	}
}

func validateVectorMetric(name string, labelNames []string) (err error) {
	err = validateMetricName(name)
	if err != nil {
		return err
	}

	return validateLabelNames(labelNames)
}

func validateHistogramMetric(name string, buckets []float64) (err error) {
	err = validateMetricName(name)
	if err != nil {
		return err
	}

	return validateBuckets(buckets)
}

func validateHistogramVecMetric(name string, buckets []float64, labelNames []string) (err error) {
	err = validateHistogramMetric(name, buckets)
	if err != nil {
		return err
	}

	err = validateLabelNames(labelNames)
	if err != nil {
		return err
	}

	if slices.Contains(labelNames, bucketLabelName) {
		return ErrInvalidLabel
	}

	return nil
}

func validateMetricName(name string) (err error) {
	if len(name) == 0 {
		return ErrInvalidName
	}

	if isInvalidMetricFirstByte(name[0]) {
		return ErrInvalidName
	}

	for idx := 1; idx < len(name); idx++ {
		if isInvalidMetricByte(name[idx]) {
			return ErrInvalidName
		}
	}

	return nil
}

func validateLabelNames(labelNames []string) (err error) {
	if len(labelNames) == 0 {
		return ErrInvalidLabel
	}

	for idx, label := range labelNames {
		err = validateLabelName(label)
		if err != nil {
			return err
		}

		if slices.Contains(labelNames[:idx], label) {
			return ErrInvalidLabel
		}
	}

	return nil
}

func validateLabelName(label string) (err error) {
	if len(label) == 0 {
		return ErrInvalidLabel
	}

	if strings.HasPrefix(label, reservedLabelPrefix) {
		return ErrInvalidLabel
	}

	if isInvalidLabelFirstByte(label[0]) {
		return ErrInvalidLabel
	}

	for idx := 1; idx < len(label); idx++ {
		if isInvalidLabelByte(label[idx]) {
			return ErrInvalidLabel
		}
	}

	return nil
}

func validateBuckets(buckets []float64) (err error) {
	if len(buckets) == 0 {
		return ErrInvalidBuckets
	}

	for idx, bound := range buckets {
		if math.IsNaN(bound) || math.IsInf(bound, 0) {
			return ErrInvalidBuckets
		}

		if idx > 0 && bound <= buckets[idx-1] {
			return ErrInvalidBuckets
		}
	}

	return nil
}

func isASCIIAlpha(ch byte) (ok bool) {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')
}

func isASCIIDigit(ch byte) (ok bool) {
	return ch >= '0' && ch <= '9'
}

func isInvalidMetricFirstByte(ch byte) (isInvalid bool) {
	isValid := isASCIIAlpha(ch) || ch == '_' || ch == ':'

	return !isValid
}

func isInvalidMetricByte(ch byte) (isInvalid bool) {
	isValid := isASCIIAlpha(ch) || isASCIIDigit(ch) || ch == '_' || ch == ':'

	return !isValid
}

func isInvalidLabelFirstByte(ch byte) (isInvalid bool) {
	isValid := isASCIIAlpha(ch) || ch == '_'

	return !isValid
}

func isInvalidLabelByte(ch byte) (isInvalid bool) {
	isValid := isASCIIAlpha(ch) || isASCIIDigit(ch) || ch == '_'

	return !isValid
}
