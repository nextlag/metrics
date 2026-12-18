# metrics

Go-библиотека метрик с экспортом в текстовом формате Prometheus.

## Установка

```bash
go get github.com/nextlag/metrics
```

## Пример

```go
package main

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/nextlag/metrics"
)

func main() {
	reg := metrics.NewRegistry()

	requests, err := reg.NewCounterVec("http_requests_total", "Total HTTP requests", "method", "status")
	if err != nil {
		slog.Error("register counter failed", "err", err)

		return
	}

	inFlight, err := reg.NewGauge("http_in_flight", "Active HTTP requests")
	if err != nil {
		slog.Error("register gauge failed", "err", err)

		return
	}

	duration, err := reg.NewHistogram("http_request_duration_seconds", "Request latency", metrics.DefaultDurationBuckets())
	if err != nil {
		slog.Error("register histogram failed", "err", err)

		return
	}

	inFlight.Inc()
	start := time.Now()

	counter, err := requests.With("GET", "200")
	if err == nil {
		counter.Inc()
	}

	duration.Observe(time.Since(start).Seconds())
	inFlight.Dec()

	mux := http.NewServeMux()
	mux.Handle("/metrics", reg.Handler())

	err = http.ListenAndServe(":9090", mux)
}
```

## Поведение

- Реестр `Registry` создаётся через `NewRegistry()` или используется как нулевое значение (`var reg metrics.Registry`), без глобального синглтона и фоновых горутин.
- Имена метрик проверяются по правилу `[a-zA-Z_:][a-zA-Z0-9_:]*`, имена лейблов - по `[a-zA-Z_][a-zA-Z0-9_]*` без префикса `__` и дублей (для `HistogramVec` также запрещено имя `le`). Проверяются коллизии с производными именами гистограмм (`_bucket`, `_sum`, `_count`).
- Бакеты гистограммы должны быть непустыми, конечными и строго возрастающими; слайс копируется при регистрации. `DefaultDurationBuckets()` возвращает свежую копию. `Observe(math.NaN())` игнорируется.
- Векторы (`CounterVec`, `GaugeVec`, `HistogramVec`) кешируют серии с lock-free чтением (`atomic.Pointer`) и стековым `uvarint`-ключом (`0 allocs/op` при попадании в кеш). Пустые векторы без серий при экспорте пропускаются.
- `WritePrometheus` буферизует вывод и сортирует семейства и серии детерминированно; ошибки записи возвращаются напрямую.
- `Handler()` отдаёт `Content-Type: text/plain; version=0.0.4; charset=utf-8` на `GET`/`HEAD` и `405 Method Not Allowed` на остальные методы.

## API

```go
func NewRegistry() *Registry

func (r *Registry) NewCounter(name, help string) (*Counter, error)
func (r *Registry) NewCounterVec(name, help string, labelNames ...string) (*CounterVec, error)
func (r *Registry) NewGauge(name, help string) (*Gauge, error)
func (r *Registry) NewGaugeVec(name, help string, labelNames ...string) (*GaugeVec, error)
func (r *Registry) NewHistogram(name, help string, buckets []float64) (*Histogram, error)
func (r *Registry) NewHistogramVec(name, help string, buckets []float64, labelNames ...string) (*HistogramVec, error)

func (r *Registry) WritePrometheus(dst io.Writer) error
func (r *Registry) Handler() http.Handler

func (c *Counter) Inc()
func (c *Counter) Add(delta uint64)
func (v *CounterVec) With(values ...string) (*Counter, error)

func (g *Gauge) Set(value float64)
func (g *Gauge) Inc()
func (g *Gauge) Dec()
func (g *Gauge) Add(delta float64)
func (v *GaugeVec) With(values ...string) (*Gauge, error)

func DefaultDurationBuckets() []float64

func (h *Histogram) Observe(value float64)
func (v *HistogramVec) With(values ...string) (*Histogram, error)

var (
	ErrInvalidName     = errors.New("invalid metric name")
	ErrInvalidLabel    = errors.New("invalid label name")
	ErrDuplicateMetric = errors.New("duplicate metric name")
	ErrInvalidBuckets  = errors.New("invalid histogram buckets")
	ErrLabelCount      = errors.New("label value count mismatch")
)
```

## Производительность

```text
goos: darwin, goarch: amd64, cpu: Intel(R) Core(TM) i7-9750H CPU @ 2.60GHz

BenchmarkCounterInc-12                          189016183     6.325 ns/op    0 B/op   0 allocs/op
BenchmarkCounterIncParallel-12                   70228142    17.06 ns/op     0 B/op   0 allocs/op
BenchmarkGaugeSet-12                            189102464     6.314 ns/op    0 B/op   0 allocs/op
BenchmarkGaugeAddParallel-12                      9073563   132.7 ns/op      0 B/op   0 allocs/op
BenchmarkHistogramObserve-12                     61958613    19.37 ns/op     0 B/op   0 allocs/op
BenchmarkHistogramObserveParallel-12              9657549   124.6 ns/op      0 B/op   0 allocs/op
BenchmarkCounterVecWithSingleLabel-12            64975498    17.47 ns/op     0 B/op   0 allocs/op
BenchmarkCounterVecWithMultiLabel-12             35622404    39.89 ns/op     0 B/op   0 allocs/op
BenchmarkCounterVecWithMultiLabelParallel-12     40580970    34.86 ns/op     0 B/op   0 allocs/op
BenchmarkGaugeVecWith-12                         43361244    26.13 ns/op     0 B/op   0 allocs/op
BenchmarkHistogramVecWith-12                     25223413    48.61 ns/op     0 B/op   0 allocs/op
BenchmarkWritePrometheus-12                        131170  9075 ns/op      688 B/op   4 allocs/op
```

```bash
go test -bench=. -benchmem ./...
```
