package metrics

import (
	"errors"
	"time"
)

const (
	durationSuffix  = "_duration_seconds"
	resultLabelName = "result"
	successResult   = "success"
	errorResult     = "error"
)

type Operation struct {
	succeeded *Histogram
	failed    *Histogram
}

func (r *Registry) NewOperation(name, help string, buckets []float64) (operation *Operation, err error) {
	if name == "" {
		return nil, errors.Join(MetricError{Metric: name}, ErrInvalidName)
	}

	durations, err := r.NewHistogramVec(name+durationSuffix, help, buckets, resultLabelName)
	if err != nil {
		return nil, err
	}

	operation = new(Operation)

	operation.succeeded, err = durations.With(successResult)
	if err != nil {
		return nil, err
	}

	operation.failed, err = durations.With(errorResult)
	if err != nil {
		return nil, err
	}

	return operation, nil
}

func (o *Operation) Record(startTime time.Time, err error) {
	durations := o.succeeded

	if err != nil {
		durations = o.failed
	}

	durations.Observe(time.Since(startTime).Seconds())
}
