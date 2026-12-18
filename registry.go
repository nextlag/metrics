package metrics

import (
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

const reservedLabelPrefix = "__"

type familySpec struct {
	name       string
	help       string
	metricType string
	bounds     []float64
}

type metricFamily interface {
	appendFamily(dst []byte) (buf []byte)
	validateGrouping(grouping map[string]string) (err error)
}

type registeredFamily struct {
	metricFamily
	name string
}

type Registry struct {
	mx             sync.Mutex
	reserved       map[string]struct{}
	families       atomic.Pointer[[]registeredFamily]
	lastExportSize atomic.Int64
}

func NewRegistry() (reg *Registry) {
	return new(Registry)
}

func Must[T any](metric T, err error) (registered T) {
	if err != nil {
		panic(err)
	}

	return metric
}

func (r *Registry) NewCounter(name, help string) (counter *Counter, err error) {
	return registerSingle(r, newCounterVec(name, help))
}

func (r *Registry) NewCounterVec(name, help string, labelNames ...string) (vec *CounterVec, err error) {
	return registerVec(r, newCounterVec(name, help), labelNames)
}

func (r *Registry) NewGauge(name, help string) (gauge *Gauge, err error) {
	return registerSingle(r, newGaugeVec(name, help))
}

func (r *Registry) NewGaugeVec(name, help string, labelNames ...string) (vec *GaugeVec, err error) {
	return registerVec(r, newGaugeVec(name, help), labelNames)
}

func (r *Registry) NewHistogram(name, help string, buckets []float64) (histogram *Histogram, err error) {
	return registerSingle(r, newHistogramVec(name, help, buckets))
}

func (r *Registry) NewHistogramVec(
	name, help string,
	buckets []float64,
	labelNames ...string,
) (vec *HistogramVec, err error) {
	return registerVec(r, newHistogramVec(name, help, buckets), labelNames)
}

func registerSingle[T sampler](reg *Registry, vec *Vec[T]) (metric T, err error) {
	err = validateSpec(vec.spec)
	if err != nil {
		return metric, err
	}

	err = reg.register(vec.spec, vec)
	if err != nil {
		return metric, err
	}

	return vec.With()
}

func registerVec[T sampler](reg *Registry, vec *Vec[T], labelNames []string) (registered *Vec[T], err error) {
	err = validateSpec(vec.spec)
	if err != nil {
		return nil, err
	}

	err = validateLabelNames(vec.spec, labelNames)
	if err != nil {
		return nil, err
	}

	vec.labelNames = slices.Clone(labelNames)

	err = reg.register(vec.spec, vec)
	if err != nil {
		return nil, err
	}

	return vec, nil
}

func (r *Registry) register(spec familySpec, family metricFamily) (err error) {
	names := collectReservedNames(spec)

	r.mx.Lock()
	defer r.mx.Unlock()

	for _, name := range names {
		_, exists := r.reserved[name]
		if exists {
			return errors.Join(MetricError{Metric: name}, ErrDuplicateMetric)
		}
	}

	if r.reserved == nil {
		r.reserved = make(map[string]struct{})
	}

	for _, name := range names {
		r.reserved[name] = struct{}{}
	}

	published := r.loadFamilies()
	families := []registeredFamily{{metricFamily: family, name: spec.name}}

	if len(published) > 0 {
		idx, _ := slices.BinarySearchFunc(published, spec.name, func(registered registeredFamily, name string) (order int) {
			return strings.Compare(registered.name, name)
		})

		families = slices.Concat(published[:idx], families, published[idx:])
	}

	r.families.Store(&families)

	return nil
}

func (r *Registry) loadFamilies() (families []registeredFamily) {
	published := r.families.Load()
	if published == nil {
		return nil
	}

	return *published
}

func collectReservedNames(spec familySpec) (names []string) {
	names = []string{spec.name}

	if spec.metricType == metricTypeHistogram {
		names = append(names, spec.name+bucketSuffix, spec.name+sumSuffix, spec.name+countSuffix)
	}

	return names
}

func validateSpec(spec familySpec) (err error) {
	if isInvalidName(spec.name, true) {
		return errors.Join(MetricError{Metric: spec.name}, ErrInvalidName)
	}

	if hasInvalidUTF8(spec.help) {
		return errors.Join(MetricError{Metric: spec.name}, ErrInvalidHelp)
	}

	if spec.metricType == metricTypeHistogram && hasInvalidBounds(spec.bounds) {
		return errors.Join(MetricError{Metric: spec.name}, ErrInvalidBuckets)
	}

	return nil
}

func validateLabelNames(spec familySpec, labelNames []string) (err error) {
	if len(labelNames) == 0 {
		return errors.Join(MetricError{Metric: spec.name}, ErrInvalidLabel)
	}

	for idx, label := range labelNames {
		isBucketLabel := label == bucketLabelName && spec.metricType == metricTypeHistogram
		isReserved := isBucketLabel || strings.HasPrefix(label, reservedLabelPrefix)
		isRepeated := slices.Contains(labelNames[:idx], label)

		if isReserved || isRepeated || isInvalidName(label, false) {
			return errors.Join(MetricError{Metric: spec.name, Label: label}, ErrInvalidLabel)
		}
	}

	return nil
}

func hasInvalidBounds(bounds []float64) (isInvalid bool) {
	for idx, bound := range bounds {
		isUnordered := idx > 0 && bound <= bounds[idx-1]

		if isUnordered || math.IsNaN(bound) || math.IsInf(bound, 0) {
			return true
		}
	}

	return len(bounds) == 0
}

func isInvalidName(name string, isColonAllowed bool) (isInvalid bool) {
	for idx := range len(name) {
		ch := name[idx]
		isLetter := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isColon := ch == ':' && isColonAllowed
		isInnerDigit := idx > 0 && ch >= '0' && ch <= '9'

		if isLetter || isColon || isInnerDigit {
			continue
		}

		return true
	}

	return name == ""
}

func hasInvalidUTF8(text string) (isInvalid bool) {
	return !utf8.ValidString(text)
}
