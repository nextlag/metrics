package metrics

import (
	"strconv"
	"sync/atomic"
)

type Counter struct {
	value atomic.Uint64
}

func (c *Counter) Inc() {
	c.value.Add(1)
}

func (c *Counter) Add(delta uint64) {
	c.value.Add(delta)
}

func (c *Counter) load() (value uint64) {
	return c.value.Load()
}

type counterFamily struct {
	name    string
	help    string
	counter *Counter
}

func (f *counterFamily) metricName() (name string) {
	return f.name
}

func (f *counterFamily) appendPrometheus(src []byte) (buf []byte) {
	buf = appendHeader(src, f.name, f.help, metricTypeCounter)
	buf = append(buf, f.name...)
	buf = append(buf, ' ')
	buf = strconv.AppendUint(buf, f.counter.load(), decimalBase)
	buf = append(buf, '\n')

	return buf
}

type CounterVec struct {
	name   string
	help   string
	labels labelMap[*Counter]
}

func (v *CounterVec) With(values ...string) (counter *Counter, err error) {
	counter, err = v.labels.getOrCreate(values, newCounter)

	return counter, err
}

func newCounter() (counter *Counter) {
	return &Counter{}
}

func (v *CounterVec) metricName() (name string) {
	return v.name
}

func (v *CounterVec) appendPrometheus(src []byte) (buf []byte) {
	entries := v.labels.snapshot()
	if len(entries) == 0 {
		return src
	}

	buf = appendHeader(src, v.name, v.help, metricTypeCounter)

	for _, entry := range entries {
		buf = append(buf, v.name...)
		buf = appendLabels(buf, v.labels.labelNames, entry.values)
		buf = append(buf, ' ')
		buf = strconv.AppendUint(buf, entry.metric.load(), decimalBase)
		buf = append(buf, '\n')
	}

	return buf
}
