package metrics

import "errors"

var (
	ErrInvalidName     = errors.New("invalid metric name")
	ErrInvalidLabel    = errors.New("invalid label name")
	ErrDuplicateMetric = errors.New("duplicate metric name")
	ErrInvalidBuckets  = errors.New("invalid histogram buckets")
	ErrLabelCount      = errors.New("label value count mismatch")
)
