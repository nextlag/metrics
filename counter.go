package metrics

import (
	"strconv"
	"sync/atomic"
)

type CounterVec = Vec[*Counter]

type Counter struct {
	value atomic.Uint64
}

func newCounter() (counter *Counter) {
	return new(Counter)
}

func newCounterVec(name, help string) (vec *CounterVec) {
	return &CounterVec{
		spec:      familySpec{name: name, help: help, metricType: metricTypeCounter},
		newSeries: newCounter,
	}
}

func (c *Counter) Inc() {
	c.value.Add(1)
}

func (c *Counter) Add(delta uint64) {
	c.value.Add(delta)
}

func (c *Counter) appendSamples(dst []byte, name string, labelNames, labelValues []string) (buf []byte) {
	buf = appendSampleName(dst, name, "", labelNames, labelValues)
	buf = strconv.AppendUint(buf, c.value.Load(), decimalBase)
	buf = append(buf, '\n')

	return buf
}
