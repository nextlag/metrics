package metrics

import (
	"math"
	"sync/atomic"
)

type atomicFloat struct {
	bits atomic.Uint64
}

func (f *atomicFloat) load() (value float64) {
	return math.Float64frombits(f.bits.Load())
}

func (f *atomicFloat) store(value float64) {
	f.bits.Store(math.Float64bits(value))
}

func (f *atomicFloat) add(delta float64) {
	for {
		oldBits := f.bits.Load()
		newBits := math.Float64bits(math.Float64frombits(oldBits) + delta)

		if f.bits.CompareAndSwap(oldBits, newBits) {
			return
		}
	}
}
