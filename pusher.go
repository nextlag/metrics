package metrics

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	metricsPath       = "metrics"
	jobLabelName      = "job"
	base64LabelSuffix = "@base64"
	emptyBase64Value  = "="
	maxPushReplySize  = 1 << 10
)

type PushConfig struct {
	URL                      string
	Job                      string
	Grouping                 map[string]string
	Interval                 time.Duration
	Timeout                  time.Duration
	Client                   *http.Client
	ReportError              func(ctx context.Context, err error)
	IsGroupDeletedOnShutdown bool
}

type Pusher struct {
	registry   *Registry
	config     PushConfig
	grouping   map[string]string
	groupURL   string
	stop       context.CancelFunc
	stopped    chan struct{}
	mx         sync.Mutex
	isFinished bool
}

func NewPusher(ctx context.Context, reg *Registry, config PushConfig) (pusher *Pusher, err error) {
	err = validatePushConfig(config)
	if err != nil {
		return nil, err
	}

	grouping := map[string]string{jobLabelName: config.Job}
	maps.Copy(grouping, config.Grouping)

	groupURL, err := buildGroupURL(config.URL, config.Job, config.Grouping)
	if err != nil {
		return nil, err
	}

	config.Client = cmp.Or(config.Client, http.DefaultClient)

	pushCtx := context.WithoutCancel(ctx)
	stopCtx, stop := context.WithCancel(pushCtx)

	pusher = &Pusher{
		registry: reg,
		config:   config,
		grouping: grouping,
		groupURL: groupURL,
		stop:     stop,
		stopped:  make(chan struct{}),
	}

	if config.Interval == 0 {
		close(pusher.stopped)

		return pusher, nil
	}

	go pusher.run(pushCtx, stopCtx)

	return pusher, nil
}

func (p *Pusher) Push(ctx context.Context) (err error) {
	families := p.registry.loadFamilies()

	for _, family := range families {
		err = family.validateGrouping(p.grouping)
		if err != nil {
			return err
		}
	}

	return p.send(ctx, http.MethodPut, p.registry.exportFamilies(families))
}

func (p *Pusher) Delete(ctx context.Context) (err error) {
	return p.send(ctx, http.MethodDelete, nil)
}

func (p *Pusher) OnShutdown(ctx context.Context) (err error) {
	p.stop()

	err = p.waitStopped(ctx)
	if err != nil {
		return err
	}

	p.mx.Lock()
	defer p.mx.Unlock()

	if p.isFinished {
		return nil
	}

	err = p.finish(ctx)
	p.isFinished = err == nil

	return err
}

func (p *Pusher) finish(ctx context.Context) (err error) {
	if p.config.IsGroupDeletedOnShutdown {
		return p.Delete(ctx)
	}

	return p.Push(ctx)
}

func (p *Pusher) waitStopped(ctx context.Context) (err error) {
	select {
	case <-p.stopped:
		return nil

	default:
	}

	select {
	case <-p.stopped:
		return nil

	case <-ctx.Done():
		return errors.Join(ErrPushNotStopped, context.Cause(ctx))
	}
}

func (p *Pusher) run(ctx, stopCtx context.Context) {
	defer close(p.stopped)

	ticker := time.NewTicker(p.config.Interval)
	defer ticker.Stop()

	for stopCtx.Err() == nil {
		select {
		case <-stopCtx.Done():
			return

		case <-ticker.C:
			err := p.Push(ctx)
			if err != nil {
				p.config.ReportError(ctx, err)
			}
		}
	}
}

func (p *Pusher) send(ctx context.Context, method string, body []byte) (err error) {
	ctx, cancel := context.WithTimeout(ctx, p.config.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, method, p.groupURL, bytes.NewReader(body))
	if err != nil {
		return errors.Join(ErrPushRequest, err)
	}

	req.Header.Set("Content-Type", prometheusContentType)

	resp, err := p.config.Client.Do(req)
	if err != nil {
		return errors.Join(ErrPushRequest, err)
	}

	if resp == nil || resp.Body == nil {
		return errors.Join(ErrPushRequest, ErrEmptyPushResponse)
	}

	defer func() { err = errors.Join(err, resp.Body.Close()) }()

	if resp.Request != nil && resp.Request.Method != method {
		return errors.Join(ErrPushRequest, ErrPushRedirected)
	}

	reply, err := io.ReadAll(io.LimitReader(resp.Body, maxPushReplySize))
	if err != nil {
		return errors.Join(ErrPushRequest, err)
	}

	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		return nil
	}

	return errors.Join(ErrPushRequest, PushStatusError{StatusCode: resp.StatusCode, Reply: string(reply)})
}

func validatePushConfig(config PushConfig) (err error) {
	checks := []struct {
		field     string
		isInvalid bool
	}{
		{field: "Job", isInvalid: config.Job == "" || hasInvalidUTF8(config.Job)},
		{field: "Interval", isInvalid: config.Interval < 0},
		{field: "Timeout", isInvalid: config.Timeout <= 0},
		{field: "ReportError", isInvalid: config.Interval > 0 && config.ReportError == nil},
	}

	for _, check := range checks {
		if check.isInvalid {
			return errors.Join(PushConfigError{Field: check.field}, ErrInvalidPushConfig)
		}
	}

	for label, value := range config.Grouping {
		isTaken := label == jobLabelName || label == bucketLabelName
		isReserved := isTaken || strings.HasPrefix(label, reservedLabelPrefix)

		if isReserved || isInvalidName(label, false) || hasInvalidUTF8(value) {
			return errors.Join(PushConfigError{Field: "Grouping", Label: label}, ErrInvalidPushConfig)
		}
	}

	return nil
}

func buildGroupURL(baseURL, job string, grouping map[string]string) (groupURL string, err error) {
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return "", errors.Join(PushConfigError{Field: "URL"}, ErrInvalidPushConfig)
	}

	segments := append([]string{metricsPath}, encodeGroupLabel(jobLabelName, job)...)

	for _, label := range slices.Sorted(maps.Keys(grouping)) {
		segments = append(segments, encodeGroupLabel(label, grouping[label])...)
	}

	isHTTP := parsed.Scheme == "http" || parsed.Scheme == "https"
	if isHTTP && parsed.Host != "" {
		return parsed.JoinPath(segments...).String(), nil
	}

	return "", errors.Join(PushConfigError{Field: "URL"}, ErrInvalidPushConfig)
}

func encodeGroupLabel(name, value string) (segments []string) {
	isUnsafeSegment := strings.Contains(value, "/") || strings.Trim(value, ".") == ""
	if isUnsafeSegment {
		encoded := base64.RawURLEncoding.EncodeToString([]byte(value))

		return []string{name + base64LabelSuffix, cmp.Or(encoded, emptyBase64Value)}
	}

	return []string{name, url.PathEscape(value)}
}
