package metrics

import (
	"errors"
	"strconv"
	"strings"
)

var (
	ErrInvalidName       = errors.New("invalid metric name")
	ErrInvalidHelp       = errors.New("invalid metric help")
	ErrInvalidLabel      = errors.New("invalid label name")
	ErrInvalidLabelValue = errors.New("invalid label value")
	ErrDuplicateMetric   = errors.New("duplicate metric name")
	ErrInvalidBuckets    = errors.New("invalid histogram buckets")
	ErrLabelCount        = errors.New("label value count mismatch")

	ErrInvalidPushConfig = errors.New("invalid push config")
	ErrPushLabelConflict = errors.New("metric label conflicts with push grouping")
	ErrPushRequest       = errors.New("push request failed")
	ErrPushRedirected    = errors.New("redirect changed the push request method")
	ErrEmptyPushResponse = errors.New("empty push response")
	ErrPushNotStopped    = errors.New("push loop did not stop in time")
)

type MetricError struct {
	Metric string
	Label  string
}

func (e MetricError) Error() (text string) {
	return describe("metric "+strconv.Quote(e.Metric), e.Label)
}

type PushConfigError struct {
	Field string
	Label string
}

func (e PushConfigError) Error() (text string) {
	return describe("push config field "+e.Field, e.Label)
}

type PushStatusError struct {
	StatusCode int
	Reply      string
}

func (e PushStatusError) Error() (text string) {
	return "status " + strconv.Itoa(e.StatusCode) + ": " + strconv.Quote(strings.TrimSpace(e.Reply))
}

func describe(subject, label string) (text string) {
	if label == "" {
		return subject
	}

	return subject + ", label " + strconv.Quote(label)
}
