package metrics

import (
	"math"
	"strconv"
	"sync/atomic"
)

type Gauge struct {
	bits atomic.Uint64
}

func (g *Gauge) Set(value float64) {
	g.bits.Store(math.Float64bits(value))
}

func (g *Gauge) Inc() {
	g.Add(1)
}

func (g *Gauge) Dec() {
	g.Add(-1)
}

func (g *Gauge) Add(delta float64) {
	for {
		oldBits := g.bits.Load()
		newBits := math.Float64bits(math.Float64frombits(oldBits) + delta)

		if g.bits.CompareAndSwap(oldBits, newBits) {
			return
		}
	}
}

func (g *Gauge) load() (value float64) {
	return math.Float64frombits(g.bits.Load())
}

type gaugeFamily struct {
	name  string
	help  string
	gauge *Gauge
}

func (f *gaugeFamily) metricName() (name string) {
	return f.name
}

func (f *gaugeFamily) appendPrometheus(src []byte) (buf []byte) {
	buf = appendHeader(src, f.name, f.help, metricTypeGauge)
	buf = append(buf, f.name...)
	buf = append(buf, ' ')
	buf = strconv.AppendFloat(buf, f.gauge.load(), 'g', -1, floatBitSize)
	buf = append(buf, '\n')

	return buf
}

type GaugeVec struct {
	name   string
	help   string
	labels labelMap[*Gauge]
}

func (v *GaugeVec) With(values ...string) (gauge *Gauge, err error) {
	gauge, err = v.labels.getOrCreate(values, newGauge)

	return gauge, err
}

func newGauge() (gauge *Gauge) {
	return &Gauge{}
}

func (v *GaugeVec) metricName() (name string) {
	return v.name
}

func (v *GaugeVec) appendPrometheus(src []byte) (buf []byte) {
	entries := v.labels.snapshot()
	if len(entries) == 0 {
		return src
	}

	buf = appendHeader(src, v.name, v.help, metricTypeGauge)

	for _, entry := range entries {
		buf = append(buf, v.name...)
		buf = appendLabels(buf, v.labels.labelNames, entry.values)
		buf = append(buf, ' ')
		buf = strconv.AppendFloat(buf, entry.metric.load(), 'g', -1, floatBitSize)
		buf = append(buf, '\n')
	}

	return buf
}
