package metrics

import "strconv"

type GaugeVec = Vec[*Gauge]

type Gauge struct {
	value atomicFloat
}

func newGauge() (gauge *Gauge) {
	return new(Gauge)
}

func newGaugeVec(name, help string) (vec *GaugeVec) {
	return &GaugeVec{
		spec:      familySpec{name: name, help: help, metricType: metricTypeGauge},
		newSeries: newGauge,
	}
}

func (g *Gauge) Set(value float64) {
	g.value.store(value)
}

func (g *Gauge) Inc() {
	g.value.add(1)
}

func (g *Gauge) Dec() {
	g.value.add(-1)
}

func (g *Gauge) Add(delta float64) {
	g.value.add(delta)
}

func (g *Gauge) appendSamples(dst []byte, name string, labelNames, labelValues []string) (buf []byte) {
	buf = appendSampleName(dst, name, "", labelNames, labelValues)
	buf = strconv.AppendFloat(buf, g.value.load(), 'g', -1, floatBitSize)
	buf = append(buf, '\n')

	return buf
}
