# metrics

Метрики для Go-приложений: отправка в Pushgateway и совместимые приёмники, отдача по HTTP в текстовом формате Prometheus. Без внешних зависимостей.

## Установка

```bash
go get github.com/nextlag/metrics
```

Go 1.27.5+.

## Push

Приложение само отправляет метрики раз в `Interval`. `Pusher` подходит как подписчик для [graceful](https://github.com/nextlag/graceful): при остановке он отправит последние значения. Регистрируйте его первым: подписчики останавливаются в обратном порядке, поэтому в последнюю отправку попадёт всё, что успели записать остальные.

В примере `importFiles` - заглушка для полезной работы.

```go
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/nextlag/graceful"
	"github.com/nextlag/metrics"
)

const importPeriod = time.Minute

type importer struct {
	imports *metrics.Operation
	stopped chan struct{}
}

func (i importer) run(ctx context.Context) {
	defer close(i.stopped)

	ticker := time.NewTicker(importPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			err := i.importFiles(ctx)
			if err != nil {
				slog.ErrorContext(ctx, "import failed", slog.String("err", err.Error()))
			}
		}
	}
}

func (i importer) importFiles(ctx context.Context) (err error) {
	startTime := time.Now()

	defer func() { i.imports.Record(startTime, err) }()

	return ctx.Err()
}

func (i importer) OnShutdown(ctx context.Context) (err error) {
	select {
	case <-i.stopped:
		return nil

	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func main() {
	err := run()
	if err != nil {
		slog.Error("app failed", slog.String("err", err.Error()))
		os.Exit(1)
	}
}

func run() (err error) {
	hostName, err := os.Hostname()
	if err != nil {
		return err
	}

	reg := metrics.NewRegistry()

	imports, err := reg.NewOperation("import", "File import", metrics.DefaultDurationBuckets())
	if err != nil {
		return err
	}

	shutdown, ctx := graceful.New(context.Background())

	pusher, err := metrics.NewPusher(ctx, reg, metrics.PushConfig{
		URL:      os.Getenv("METRICS_PUSH_URL"),
		Job:      "importer",
		Grouping: map[string]string{"instance": hostName},
		Interval: 15 * time.Second,
		Timeout:  5 * time.Second,
		ReportError: func(ctx context.Context, err error) {
			slog.ErrorContext(ctx, "push metrics failed", slog.String("err", err.Error()))
		},
	})
	if err != nil {
		return err
	}

	_, err = shutdown.Register(pusher)
	if err != nil {
		return errors.Join(err, shutdown.Wait())
	}

	worker := importer{imports: imports, stopped: make(chan struct{})}

	_, err = shutdown.Register(worker)
	if err != nil {
		return errors.Join(err, shutdown.Wait())
	}

	go worker.run(ctx)

	return shutdown.Wait()
}
```

| Поле `PushConfig` | Что задаёт |
|---|---|
| `URL` | Адрес приёмника: `http://host:9091` для Pushgateway, `http://host:8428/api/v1/import/prometheus` для VictoriaMetrics. Логин и пароль можно указать в адресе: `http://user:password@host:9091`. Указывайте конечный адрес: если сервер перенаправит запрос ответом `301`-`303`, `Push` вернёт `ErrPushRedirected` |
| `Job` | Имя приложения, станет лейблом `job` |
| `Grouping` | Остальные лейблы группы, кроме `job` и `le`. Если экземпляров несколько, нужен уникальный `instance`, иначе они затирают метрики друг друга |
| `Interval` | Период отправки, первая будет через `Interval` после старта. `0` - только по вызову `Push` и при остановке |
| `Timeout` | Предел одной отправки, обязателен |
| `Client` | Свой `http.Client`, например с токеном или сертификатом. По умолчанию `http.DefaultClient` |
| `ReportError` | Получает ошибки фоновой отправки. Обязателен, если `Interval` больше нуля. Вызывается из цикла отправки, поэтому не должен блокироваться |
| `IsGroupDeletedOnShutdown` | При остановке удалить группу вместо последней отправки. Только для Pushgateway |

**Остановка.** Отмена `ctx`, переданного в `NewPusher`, отправку не останавливает, это делает только `OnShutdown`. Без `graceful` вызывайте его сами. Вызов может занять до двух `Timeout`: сначала дожидается отправки, которая уже идёт, потом делает последнюю. У `graceful` по умолчанию 30 секунд на всех подписчиков, `Pusher` среди них последний. Если время вышло, последней отправки не будет. Ошибку `OnShutdown` возвращает, `graceful` передаёт её в `Wait`. После ошибки вызов можно повторить, после успеха повторный вызов ничего не отправляет.

**Старые группы.** Pushgateway хранит группу, пока её не удалят, и отдаёт старые значения как свежие. Если `instance` каждый раз новый, включите `IsGroupDeletedOnShutdown` или вызывайте `Delete`. Значения, которые Prometheus не успел забрать до удаления, пропадут. В VictoriaMetrics групп нет: `Delete` там ничего не удаляет, серия просто перестаёт обновляться.

**Как читать в Prometheus.** Для Pushgateway нужен `honor_labels: true`, иначе `job` приложения превратится в `exported_job`:

```yaml
scrape_configs:
  - job_name: pushgateway
    honor_labels: true
    static_configs:
      - targets: ["pushgateway:9091"]
```

Метрики `up` у такого приложения нет. Молчит ли оно, видно по времени последней отправки:

```promql
time() - push_time_seconds{job="importer"} > 60
```

## Разовая задача

Фоновый цикл не нужен: `Interval` остаётся нулевым, `Push` вызывается в конце работы. `exportFiles` - заглушка для полезной работы.

```go
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/nextlag/metrics"
)

func main() {
	err := run(context.Background())
	if err != nil {
		slog.Error("job failed", slog.String("err", err.Error()))
		os.Exit(1)
	}
}

func run(ctx context.Context) (err error) {
	reg := metrics.NewRegistry()

	exports, err := reg.NewOperation("export", "Nightly export", metrics.DefaultDurationBuckets())
	if err != nil {
		return err
	}

	pusher, err := metrics.NewPusher(ctx, reg, metrics.PushConfig{
		URL:     os.Getenv("METRICS_PUSH_URL"),
		Job:     "nightly_export",
		Timeout: 5 * time.Second,
	})
	if err != nil {
		return err
	}

	startTime := time.Now()

	err = exportFiles(ctx)
	exports.Record(startTime, err)

	return errors.Join(err, pusher.Push(ctx))
}

func exportFiles(ctx context.Context) (err error) {
	return ctx.Err()
}
```

Каждый запуск начинает с пустого реестра, поэтому в приёмнике лежит итог последнего запуска, а не сумма, и `rate` здесь не подходит. Упал ли последний запуск и давно ли он был:

```promql
export_duration_seconds_count{job="nightly_export", result="error"} > 0
time() - push_time_seconds{job="nightly_export"} > 86400
```

## Pull

```go
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/nextlag/graceful"
	"github.com/nextlag/metrics"
)

var (
	registry = metrics.NewRegistry()
	startups = metrics.Must(registry.NewCounter("app_startups_total", "Application starts"))
)

type metricsServer struct {
	*http.Server
}

func (s metricsServer) OnShutdown(ctx context.Context) (err error) {
	return s.Shutdown(ctx)
}

func main() {
	err := run()
	if err != nil {
		slog.Error("app failed", slog.String("err", err.Error()))
		os.Exit(1)
	}
}

func run() (err error) {
	startups.Inc()

	mux := http.NewServeMux()
	mux.Handle("/metrics", registry.HandlerWithErrors(func(ctx context.Context, err error) {
		slog.WarnContext(ctx, "write metrics failed", slog.String("err", err.Error()))
	}))

	server := metricsServer{&http.Server{
		Addr:              os.Getenv("METRICS_ADDR"),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}}

	shutdown, _ := graceful.New(context.Background())

	_, err = shutdown.Register(server)
	if err != nil {
		return errors.Join(err, shutdown.Wait())
	}

	serveErr := make(chan error, 1)

	go func() {
		defer close(serveErr)

		listenErr := server.ListenAndServe()
		if errors.Is(listenErr, http.ErrServerClosed) {
			return
		}

		serveErr <- listenErr

		shutdown.Shutdown()
	}()

	return errors.Join(shutdown.Wait(), <-serveErr)
}
```

Обработчик отвечает на `GET` и `HEAD`, на остальные методы - `405`. Если ошибки записи ответа не нужны, вместо `HandlerWithErrors` подойдёт `Handler()`.

`Must` превращает ошибку регистрации в панику. Он удобен для переменных уровня пакета.

## Измерение операции

`Operation` - одна гистограмма `<name>_duration_seconds` с лейблом `result` (`success` или `error`). Из неё считаются частота, доля ошибок и длительность.

```go
loads, err := reg.NewOperation("load", "Item load", metrics.DefaultDurationBuckets())
if err != nil {
	return err
}

store := &Store{loads: loads}
```

```go
func (s *Store) Load(ctx context.Context, id string) (item Item, err error) {
	startTime := time.Now()

	defer func() { s.loads.Record(startTime, err) }()

	return s.read(ctx, id)
}
```

Результат `err` должен быть именованным, иначе `defer` его не увидит.

```promql
sum(rate(load_duration_seconds_count[5m]))
sum(rate(load_duration_seconds_count{result="error"}[5m])) / sum(rate(load_duration_seconds_count[5m]))
histogram_quantile(0.95, sum by (le) (rate(load_duration_seconds_bucket[5m])))
```

## Серии с лейблами

```go
files, err := reg.NewCounterVec("files_total", "Processed files", "file", "reason")
if err != nil {
	return err
}

series, err := files.With("a.csv", "ok")
if err != nil {
	return err
}

series.Inc()

isDeleted, err := files.Delete("a.csv", "ok")
deletedCount, err := files.DeleteByLabel("file", "a.csv")
```

- `With` создаёт серию при первом обращении. Вместе с ошибкой возвращается `nil`, поэтому ошибку нужно обработать: значение лейбла может прийти из запроса и оказаться не UTF-8.
- Серия живёт, пока её не удалят. Значения, которых может быть сколько угодно (имя файла, идентификатор, адрес страницы), удаляйте через `Delete` или `DeleteByLabel`.
- Указатель на удалённую серию продолжает работать, но в вывод не попадает. Следующий `With` создаст серию с нуля.

## Поведение

- `Registry` создаётся через `NewRegistry()` или как нулевое значение. Глобального состояния нет. Фоновая горутина есть только у `Pusher` с ненулевым `Interval`.
- Имена метрик: `[a-zA-Z_:][a-zA-Z0-9_:]*`. Имена лейблов: `[a-zA-Z_][a-zA-Z0-9_]*` без префикса `__` и повторов, у гистограмм ещё и без `le`. Занятые гистограммой имена `_bucket`, `_sum`, `_count` повторно не регистрируются.
- Ошибки регистрации и `With` содержат `MetricError` с именем метрики и лейбла. Причина проверяется через `errors.Is`.
- Бакеты гистограммы непустые, конечные, строго возрастают. `Observe` пропускает `NaN` и бесконечности: одно такое значение навсегда испортило бы `_sum`.
- `_count` гистограммы всегда равен сумме бакетов. `_sum` может расходиться с ним в обе стороны на наблюдения, которые записываются в этот момент.
- Поиск существующей серии не берёт блокировок. Память не выделяется, если ключ из значений лейблов укладывается в 256 байт, а с одним лейблом - при любой длине.
- Семейства и серии выводятся в постоянном порядке. Векторы без серий пропускаются.
- `Push` отправляет `PUT`: в Pushgateway группа заменяется целиком, поэтому удалённые серии исчезают и там. Лейблы `job` и лейблы из `Grouping` нельзя использовать в самих метриках, иначе `Push` вернёт `ErrPushLabelConflict`.

## API

```go
func NewRegistry() *Registry
func Must[T any](metric T, err error) T

func (r *Registry) NewCounter(name, help string) (*Counter, error)
func (r *Registry) NewCounterVec(name, help string, labelNames ...string) (*CounterVec, error)
func (r *Registry) NewGauge(name, help string) (*Gauge, error)
func (r *Registry) NewGaugeVec(name, help string, labelNames ...string) (*GaugeVec, error)
func (r *Registry) NewHistogram(name, help string, buckets []float64) (*Histogram, error)
func (r *Registry) NewHistogramVec(name, help string, buckets []float64, labelNames ...string) (*HistogramVec, error)
func (r *Registry) NewOperation(name, help string, buckets []float64) (*Operation, error)

func (r *Registry) WritePrometheus(dst io.Writer) error
func (r *Registry) Handler() http.Handler
func (r *Registry) HandlerWithErrors(report func(ctx context.Context, err error)) http.Handler

func (c *Counter) Inc()
func (c *Counter) Add(delta uint64)

func (g *Gauge) Set(value float64)
func (g *Gauge) Inc()
func (g *Gauge) Dec()
func (g *Gauge) Add(delta float64)

func DefaultDurationBuckets() []float64
func (h *Histogram) Observe(value float64)

func (o *Operation) Record(startTime time.Time, err error)

type CounterVec = Vec[*Counter]
type GaugeVec = Vec[*Gauge]
type HistogramVec = Vec[*Histogram]

func (v *Vec[T]) With(values ...string) (T, error)
func (v *Vec[T]) Delete(values ...string) (isDeleted bool, err error)
func (v *Vec[T]) DeleteByLabel(labelName, value string) (deletedCount int, err error)

func NewPusher(ctx context.Context, reg *Registry, config PushConfig) (*Pusher, error)
func (p *Pusher) Push(ctx context.Context) error
func (p *Pusher) Delete(ctx context.Context) error
func (p *Pusher) OnShutdown(ctx context.Context) error
```

Ошибки: `ErrInvalidName`, `ErrInvalidHelp`, `ErrInvalidLabel`, `ErrInvalidLabelValue`, `ErrDuplicateMetric`, `ErrInvalidBuckets`, `ErrLabelCount`, `ErrInvalidPushConfig`, `ErrPushLabelConflict`, `ErrPushRequest`, `ErrPushRedirected`, `ErrEmptyPushResponse`, `ErrPushNotStopped`. Подробности: `MetricError`, `PushConfigError`, `PushStatusError`.

## Производительность

```text
goos: darwin
goarch: amd64
cpu: Intel(R) Core(TM) i7-9750H CPU @ 2.60GHz
BenchmarkCounterInc-12                          	189136645	         6.352 ns/op	       0 B/op	       0 allocs/op
BenchmarkCounterIncParallel-12                  	65465104	        18.75 ns/op	       0 B/op	       0 allocs/op
BenchmarkGaugeSet-12                            	187572555	         6.365 ns/op	       0 B/op	       0 allocs/op
BenchmarkGaugeAddParallel-12                    	11599477	       102.7 ns/op	       0 B/op	       0 allocs/op
BenchmarkHistogramObserve-12                    	75792002	        15.39 ns/op	       0 B/op	       0 allocs/op
BenchmarkHistogramObserveParallel-12            	10192464	       114.8 ns/op	       0 B/op	       0 allocs/op
BenchmarkCounterVecWithSingleLabel-12           	38312134	        27.01 ns/op	       0 B/op	       0 allocs/op
BenchmarkCounterVecWithMultiLabel-12            	29354024	        40.55 ns/op	       0 B/op	       0 allocs/op
BenchmarkCounterVecWithMultiLabelParallel-12    	46895121	        25.69 ns/op	       0 B/op	       0 allocs/op
BenchmarkGaugeVecWith-12                        	39248538	        27.55 ns/op	       0 B/op	       0 allocs/op
BenchmarkHistogramVecWith-12                    	23047866	        51.19 ns/op	       0 B/op	       0 allocs/op
BenchmarkWritePrometheus-12                     	  113538	     10593 ns/op	    8680 B/op	      14 allocs/op
BenchmarkCounterVecCreateSeries/100-12          	   39516	     30459 ns/op	   24235 B/op	     840 allocs/op
BenchmarkCounterVecCreateSeries/1000-12         	    3717	    326642 ns/op	  242102 B/op	    9266 allocs/op
BenchmarkCounterVecCreateSeries/10000-12        	     315	   3784622 ns/op	 2461682 B/op	   93789 allocs/op
```

```bash
go test -run '^$' -bench . -benchmem ./...
```
