package metrics_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/nextlag/metrics"
)

const (
	expectedContentType = "text/plain; version=0.0.4; charset=utf-8"
	expectedAllow       = "GET, HEAD"
)

var (
	errTestWrite  = errors.New("write failed")
	errTestOutput = errors.New("unexpected prometheus output")
)

type testFailWriter struct {
	err error
}

func (w testFailWriter) Write(_ []byte) (int, error) {
	return 0, w.err
}

type testFailResponseWriter struct {
	header         http.Header
	writeHeaderCnt int
	lastStatus     int
	err            error
}

func newTestFailResponseWriter(err error) *testFailResponseWriter {
	return &testFailResponseWriter{
		header: make(http.Header),
		err:    err,
	}
}

func (w *testFailResponseWriter) Header() http.Header {
	return w.header
}

func (w *testFailResponseWriter) WriteHeader(statusCode int) {
	w.writeHeaderCnt++

	w.lastStatus = statusCode
}

func (w *testFailResponseWriter) Write(_ []byte) (int, error) {
	return 0, w.err
}

func TestRegistryNameValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		register    func(reg *metrics.Registry) error
		expectedErr error
	}{
		{
			name:        "empty_metric_name",
			register:    registerCounterErr("", "help"),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "metric_name_starts_with_digit",
			register:    registerCounterErr("1requests", "help"),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "metric_name_with_dash",
			register:    registerCounterErr("http-requests", "help"),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "valid_metric_name_with_colon",
			register:    registerCounterErr(":http_requests:total_1", "help"),
			expectedErr: nil,
		},
		{
			name:        "invalid_gauge_name",
			register:    registerGaugeErr("bad-gauge", "help"),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "invalid_gauge_vec_name",
			register:    registerGaugeVecErr("bad-vec", "help", "k"),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "invalid_histogram_name",
			register:    registerHistogramErr("bad-hist", "help", []float64{0.1}),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "invalid_histogram_vec_name",
			register:    registerHistogramVecErr("bad-hvec", "help", []float64{0.1}, "k"),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "empty_operation_name",
			register:    registerOperationErr("", "help", []float64{0.1}),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "invalid_utf8_help",
			register:    registerCounterErr("requests_total", "help \xff"),
			expectedErr: metrics.ErrInvalidHelp,
		},
		{
			name:        "invalid_name_is_reported_before_label",
			register:    registerCounterVecErr("bad-name", "help", "bad-label"),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "invalid_name_is_reported_before_buckets",
			register:    registerHistogramErr("bad-name", "help", nil),
			expectedErr: metrics.ErrInvalidName,
		},
		{
			name:        "duplicate_metric_name_same_type",
			register:    registerDuplicateCounter,
			expectedErr: metrics.ErrDuplicateMetric,
		},
		{
			name:        "duplicate_metric_name_different_type",
			register:    registerDuplicateCrossType,
			expectedErr: metrics.ErrDuplicateMetric,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			err := test.register(reg)
			assertErrorIs(tt, err, test.expectedErr)
		})
	}
}

func TestRegistryHistogramSeriesCollisionsAndZeroValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		run         func() error
		expectedErr error
	}{
		{
			name:        "counter_collides_with_histogram_count",
			run:         registerCollisionHistThenCounter("dur", "dur_count"),
			expectedErr: metrics.ErrDuplicateMetric,
		},
		{
			name:        "counter_collides_with_histogram_sum",
			run:         registerCollisionHistThenCounter("dur", "dur_sum"),
			expectedErr: metrics.ErrDuplicateMetric,
		},
		{
			name:        "counter_collides_with_histogram_bucket",
			run:         registerCollisionHistThenCounter("dur", "dur_bucket"),
			expectedErr: metrics.ErrDuplicateMetric,
		},
		{
			name:        "histogram_collides_with_existing_counter_count",
			run:         registerCollisionCounterThenHist("dur_count", "dur"),
			expectedErr: metrics.ErrDuplicateMetric,
		},
		{
			name:        "histogram_vec_collides_with_existing_gauge_sum",
			run:         registerCollisionGaugeThenHistVec("dur_sum", "dur"),
			expectedErr: metrics.ErrDuplicateMetric,
		},
		{
			name: "zero_value_registry_registers_and_exports",
			run: func() error {
				var reg metrics.Registry

				counter, err := reg.NewCounter("zero_reg_total", "")
				if err != nil {
					return err
				}

				counter.Inc()

				var buf bytes.Buffer

				err = reg.WritePrometheus(&buf)
				if err != nil {
					return err
				}

				if buf.String() != "# TYPE zero_reg_total counter\nzero_reg_total 1\n" {
					return errTestOutput
				}

				return nil
			},
			expectedErr: nil,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			err := test.run()
			assertErrorIs(tt, err, test.expectedErr)
		})
	}
}

func TestRegistryLabelAndBucketValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		register    func(reg *metrics.Registry) error
		expectedErr error
	}{
		{
			name:        "empty_label_list",
			register:    registerCounterVecErr("req_total", "help"),
			expectedErr: metrics.ErrInvalidLabel,
		},
		{
			name:        "empty_label_name",
			register:    registerCounterVecErr("req_total", "help", ""),
			expectedErr: metrics.ErrInvalidLabel,
		},
		{
			name:        "label_starts_with_digit",
			register:    registerCounterVecErr("req_total", "help", "1method"),
			expectedErr: metrics.ErrInvalidLabel,
		},
		{
			name:        "label_with_colon",
			register:    registerCounterVecErr("req_total", "help", "http:method"),
			expectedErr: metrics.ErrInvalidLabel,
		},
		{
			name:        "label_with_reserved_prefix",
			register:    registerCounterVecErr("req_total", "help", "__name__"),
			expectedErr: metrics.ErrInvalidLabel,
		},
		{
			name:        "duplicate_label_names",
			register:    registerCounterVecErr("req_total", "help", "method", "method"),
			expectedErr: metrics.ErrInvalidLabel,
		},
		{
			name:        "histogram_vec_reserved_le_label",
			register:    registerHistogramVecErr("lat_sec", "help", []float64{0.1}, "method", "le"),
			expectedErr: metrics.ErrInvalidLabel,
		},
		{
			name:        "counter_vec_allows_le_label",
			register:    registerCounterVecErr("req_total", "help", "le"),
			expectedErr: nil,
		},
		{
			name:        "empty_histogram_buckets",
			register:    registerHistogramErr("lat_sec", "help", nil),
			expectedErr: metrics.ErrInvalidBuckets,
		},
		{
			name:        "unsorted_histogram_buckets",
			register:    registerHistogramErr("lat_sec", "help", []float64{0.5, 0.1}),
			expectedErr: metrics.ErrInvalidBuckets,
		},
		{
			name:        "duplicate_histogram_buckets",
			register:    registerHistogramErr("lat_sec", "help", []float64{0.1, 0.1}),
			expectedErr: metrics.ErrInvalidBuckets,
		},
		{
			name:        "nan_histogram_bucket",
			register:    registerHistogramErr("lat_sec", "help", []float64{math.NaN()}),
			expectedErr: metrics.ErrInvalidBuckets,
		},
		{
			name:        "inf_histogram_bucket",
			register:    registerHistogramErr("lat_sec", "help", []float64{0.1, math.Inf(1)}),
			expectedErr: metrics.ErrInvalidBuckets,
		},
		{
			name:        "neg_inf_histogram_bucket",
			register:    registerHistogramErr("lat_sec", "help", []float64{math.Inf(-1), 0.1}),
			expectedErr: metrics.ErrInvalidBuckets,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			err := test.register(reg)
			assertErrorIs(tt, err, test.expectedErr)
		})
	}
}

func TestCounterAndVec(t *testing.T) {
	t.Parallel()

	long128 := strings.Repeat("b", 128)
	long200 := strings.Repeat("a", 200)

	tests := []struct {
		name           string
		run            func(tt *testing.T, reg *metrics.Registry)
		expectedOutput string
	}{
		{
			name: "static_counter_inc_and_add",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				counter := mustCounter(tt, reg, "jobs_total", "Total jobs")
				counter.Inc()
				counter.Add(4)
				counter.Add(0)
			},
			expectedOutput: "# HELP jobs_total Total jobs\n# TYPE jobs_total counter\njobs_total 5\n",
		},
		{
			name: "counter_vec_caches_series_and_avoids_key_collisions",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				vec := mustCounterVec(tt, reg, "rpc_total", "RPC calls", "a", "b")

				first := mustCounterSeries(tt, vec, "x:y", "z")
				again := mustCounterSeries(tt, vec, "x:y", "z")
				other := mustCounterSeries(tt, vec, "x", "y:z")
				nulSeries := mustCounterSeries(tt, vec, "x\x00y", "z")

				first.Inc()
				again.Add(2)
				other.Inc()
				nulSeries.Add(5)
			},
			expectedOutput: "" +
				"# HELP rpc_total RPC calls\n" +
				"# TYPE rpc_total counter\n" +
				"rpc_total{a=\"x\",b=\"y:z\"} 1\n" +
				"rpc_total{a=\"x\x00y\",b=\"z\"} 5\n" +
				"rpc_total{a=\"x:y\",b=\"z\"} 3\n",
		},
		{
			name: "counter_vec_varint_boundaries_and_value_slice_isolation",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				vec := mustCounterVec(tt, reg, "varint_total", "", "k1", "k2")

				input := []string{long128, "short"}
				mustCounterSeries(tt, vec, input...).Inc()

				input[0] = "mutated"

				mustCounterSeries(tt, vec, long128, "short").Inc()
				mustCounterSeries(tt, vec, long200, long200).Add(3)
				mustCounterSeries(tt, vec, long200, long200).Inc()
			},
			expectedOutput: "" +
				"# TYPE varint_total counter\n" +
				"varint_total{k1=\"" + long200 + "\",k2=\"" + long200 + "\"} 4\n" +
				"varint_total{k1=\"" + long128 + "\",k2=\"short\"} 2\n",
		},
		{
			name: "counter_vec_label_count_mismatch",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				vec := mustCounterVec(tt, reg, "http_total", "", "method", "code")

				_, err := vec.With("GET")
				assertErrorIs(tt, err, metrics.ErrLabelCount)

				_, err = vec.With("GET", "200", "extra")
				assertErrorIs(tt, err, metrics.ErrLabelCount)
			},
			expectedOutput: "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			test.run(tt, reg)
			assertPrometheusOutput(tt, reg, test.expectedOutput)
		})
	}
}

func TestGaugeAndVec(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		run            func(tt *testing.T, reg *metrics.Registry)
		expectedOutput string
	}{
		{
			name: "static_gauge_set_inc_dec_add",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				gauge := mustGauge(tt, reg, "temp_c", "Current temperature")
				gauge.Set(10.5)
				gauge.Inc()
				gauge.Dec()
				gauge.Dec()
				gauge.Add(-12)
			},
			expectedOutput: "# HELP temp_c Current temperature\n# TYPE temp_c gauge\ntemp_c -2.5\n",
		},
		{
			name: "gauge_special_float_values",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				vec := mustGaugeVec(tt, reg, "special_val", "", "kind")
				mustGaugeSeries(tt, vec, "pos_inf").Set(math.Inf(1))
				mustGaugeSeries(tt, vec, "neg_inf").Set(math.Inf(-1))
				mustGaugeSeries(tt, vec, "nan").Set(math.NaN())
			},
			expectedOutput: "" +
				"# TYPE special_val gauge\n" +
				"special_val{kind=\"nan\"} NaN\n" +
				"special_val{kind=\"neg_inf\"} -Inf\n" +
				"special_val{kind=\"pos_inf\"} +Inf\n",
		},
		{
			name: "gauge_vec_series_and_label_mismatch",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				vec := mustGaugeVec(tt, reg, "queue_size", "Queue size", "name")

				_, err := vec.With()
				assertErrorIs(tt, err, metrics.ErrLabelCount)

				mustGaugeSeries(tt, vec, "emails").Set(3)
				mustGaugeSeries(tt, vec, "emails").Add(1.5)
				mustGaugeSeries(tt, vec, "alerts").Inc()
			},
			expectedOutput: "" +
				"# HELP queue_size Queue size\n" +
				"# TYPE queue_size gauge\n" +
				"queue_size{name=\"alerts\"} 1\n" +
				"queue_size{name=\"emails\"} 4.5\n",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			test.run(tt, reg)
			assertPrometheusOutput(tt, reg, test.expectedOutput)
		})
	}
}

func TestHistogramAndVec(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		run            func(tt *testing.T, reg *metrics.Registry)
		expectedOutput string
	}{
		{
			name: "static_histogram_boundaries_nan_and_bucket_copy",
			run:  runStaticHistogramCase,
			expectedOutput: "" +
				"# HELP req_seconds Latency\n" +
				"# TYPE req_seconds histogram\n" +
				"req_seconds_bucket{le=\"0.1\"} 2\n" +
				"req_seconds_bucket{le=\"0.5\"} 3\n" +
				"req_seconds_bucket{le=\"1\"} 3\n" +
				"req_seconds_bucket{le=\"+Inf\"} 4\n" +
				"req_seconds_sum 3.15\n" +
				"req_seconds_count 4\n",
		},
		{
			name: "empty_and_negative_bucket_histogram",
			run:  runEmptyAndNegativeHistogramCase,
			expectedOutput: "" +
				"# TYPE a_empty histogram\n" +
				"a_empty_bucket{le=\"1\"} 0\n" +
				"a_empty_bucket{le=\"+Inf\"} 0\n" +
				"a_empty_sum 0\n" +
				"a_empty_count 0\n" +
				"# TYPE b_neg histogram\n" +
				"b_neg_bucket{le=\"-1\"} 1\n" +
				"b_neg_bucket{le=\"0\"} 2\n" +
				"b_neg_bucket{le=\"1\"} 2\n" +
				"b_neg_bucket{le=\"+Inf\"} 2\n" +
				"b_neg_sum -2\n" +
				"b_neg_count 2\n",
		},
		{
			name: "default_duration_buckets_returns_fresh_copy",
			run:  runDefaultDurationBucketsCase,
			expectedOutput: "" +
				"# TYPE dur_sec histogram\n" +
				"dur_sec_bucket{le=\"0.005\"} 1\n" +
				"dur_sec_bucket{le=\"0.01\"} 1\n" +
				"dur_sec_bucket{le=\"+Inf\"} 1\n" +
				"dur_sec_sum 0.005\n" +
				"dur_sec_count 1\n",
		},
		{
			name: "histogram_vec_series_and_label_mismatch",
			run:  runHistogramVecCase,
			expectedOutput: "" +
				"# HELP db_seconds DB latency\n" +
				"# TYPE db_seconds histogram\n" +
				"db_seconds_bucket{op=\"insert\",le=\"0.1\"} 0\n" +
				"db_seconds_bucket{op=\"insert\",le=\"1\"} 0\n" +
				"db_seconds_bucket{op=\"insert\",le=\"+Inf\"} 1\n" +
				"db_seconds_sum{op=\"insert\"} 2\n" +
				"db_seconds_count{op=\"insert\"} 1\n" +
				"db_seconds_bucket{op=\"select\",le=\"0.1\"} 1\n" +
				"db_seconds_bucket{op=\"select\",le=\"1\"} 1\n" +
				"db_seconds_bucket{op=\"select\",le=\"+Inf\"} 1\n" +
				"db_seconds_sum{op=\"select\"} 0.1\n" +
				"db_seconds_count{op=\"select\"} 1\n",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			test.run(tt, reg)
			assertPrometheusOutput(tt, reg, test.expectedOutput)
		})
	}
}

func runStaticHistogramCase(tt *testing.T, reg *metrics.Registry) {
	tt.Helper()

	buckets := []float64{0.1, 0.5, 1}
	hist := mustHistogram(tt, reg, "req_seconds", "Latency", buckets)

	buckets[0] = 999

	hist.Observe(0.05)
	hist.Observe(0.1)
	hist.Observe(0.5)
	hist.Observe(2.5)
	hist.Observe(math.NaN())
}

func runEmptyAndNegativeHistogramCase(tt *testing.T, reg *metrics.Registry) {
	tt.Helper()

	mustHistogram(tt, reg, "a_empty", "", []float64{1})

	neg := mustHistogram(tt, reg, "b_neg", "", []float64{-1, 0, 1})
	neg.Observe(-2)
	neg.Observe(0)
}

func runDefaultDurationBucketsCase(tt *testing.T, reg *metrics.Registry) {
	tt.Helper()

	first := metrics.DefaultDurationBuckets()

	first[0] = 999

	second := metrics.DefaultDurationBuckets()
	if second[0] == 999 {
		tt.Fatal("DefaultDurationBuckets returned shared slice")
	}

	hist := mustHistogram(tt, reg, "dur_sec", "", second[:2])
	hist.Observe(0.005)
}

func runHistogramVecCase(tt *testing.T, reg *metrics.Registry) {
	tt.Helper()

	vec := mustHistogramVec(tt, reg, "db_seconds", "DB latency", []float64{0.1, 1}, "op")

	_, err := vec.With("select", "extra")
	assertErrorIs(tt, err, metrics.ErrLabelCount)

	mustHistogramSeries(tt, vec, "select").Observe(0.1)
	mustHistogramSeries(tt, vec, "insert").Observe(2)
}

func TestWritePrometheus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		setup          func(tt *testing.T, reg *metrics.Registry)
		failWriter     bool
		expectedOutput string
		expectedErr    error
	}{
		{
			name:           "empty_registry_produces_empty_output",
			setup:          func(_ *testing.T, _ *metrics.Registry) {},
			expectedOutput: "",
		},
		{
			name:  "all_six_family_types_sorted_and_empty_vecs_skipped",
			setup: setupAllFamilyTypes,
			expectedOutput: "" +
				"# TYPE m1_counter counter\n" +
				"m1_counter 1\n" +
				"# HELP m2_cvec line1\\nline2\\\\end\n" +
				"# TYPE m2_cvec counter\n" +
				"m2_cvec{path=\"/a\\\"b\\\\c\\nd\"} 1\n" +
				"# TYPE m3_gauge gauge\n" +
				"m3_gauge 2\n" +
				"# TYPE m4_gvec gauge\n" +
				"m4_gvec{k=\"v\"} 3\n" +
				"# TYPE m5_hist histogram\n" +
				"m5_hist_bucket{le=\"1\"} 1\n" +
				"m5_hist_bucket{le=\"+Inf\"} 1\n" +
				"m5_hist_sum 0.5\n" +
				"m5_hist_count 1\n" +
				"# TYPE m6_hvec histogram\n" +
				"m6_hvec_bucket{k=\"v\",le=\"1\"} 1\n" +
				"m6_hvec_bucket{k=\"v\",le=\"+Inf\"} 1\n" +
				"m6_hvec_sum{k=\"v\"} 0.25\n" +
				"m6_hvec_count{k=\"v\"} 1\n",
		},
		{
			name: "oversized_output_releases_buffer_cleanly",
			setup: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				help := strings.Repeat("x", 1<<20)
				mustCounter(tt, reg, "big_metric", help).Inc()

				got := scrapePrometheus(tt, reg)
				if !strings.HasSuffix(got, "big_metric 1\n") {
					tt.Fatalf("unexpected oversized scrape tail: %q", got[len(got)-32:])
				}
			},
			expectedOutput: "# HELP big_metric " + strings.Repeat("x", 1<<20) +
				"\n# TYPE big_metric counter\nbig_metric 1\n",
		},
		{
			name: "writer_error_returned_directly",
			setup: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				mustCounter(tt, reg, "req_total", "Total").Inc()
			},
			failWriter:  true,
			expectedErr: errTestWrite,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			test.setup(tt, reg)

			if test.failWriter {
				err := reg.WritePrometheus(testFailWriter{err: errTestWrite})
				assertErrorIs(tt, err, test.expectedErr)

				return
			}

			assertPrometheusOutput(tt, reg, test.expectedOutput)
		})
	}
}

func TestHandler(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		method         string
		failWrite      bool
		expectedStatus int
		expectedType   string
		expectedBody   string
	}{
		{
			name:           "get_returns_prometheus_metrics",
			method:         http.MethodGet,
			expectedStatus: http.StatusOK,
			expectedType:   expectedContentType,
			expectedBody:   "# HELP up Service up\n# TYPE up gauge\nup 1\n",
		},
		{
			name:           "head_returns_headers_without_body",
			method:         http.MethodHead,
			expectedStatus: http.StatusOK,
			expectedType:   expectedContentType,
			expectedBody:   "",
		},
		{
			name:           "post_returns_method_not_allowed",
			method:         http.MethodPost,
			expectedStatus: http.StatusMethodNotAllowed,
		},
		{
			name:           "put_returns_method_not_allowed",
			method:         http.MethodPut,
			expectedStatus: http.StatusMethodNotAllowed,
		},
		{
			name:         "write_error_does_not_overwrite_headers_with_500",
			method:       http.MethodGet,
			failWrite:    true,
			expectedType: expectedContentType,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			mustGauge(tt, reg, "up", "Service up").Set(1)

			req := httptest.NewRequestWithContext(tt.Context(), test.method, "/metrics", http.NoBody)

			if test.failWrite {
				assertHandlerFailWrite(tt, reg, req, test.expectedType)

				return
			}

			assertHandlerResponse(tt, reg, req, test.expectedStatus, test.expectedType, test.expectedBody)
		})
	}
}

func assertHandlerFailWrite(tt *testing.T, reg *metrics.Registry, req *http.Request, expectedType string) {
	tt.Helper()

	var reported error

	failResp := newTestFailResponseWriter(errTestWrite)
	handler := reg.HandlerWithErrors(func(_ context.Context, err error) { reported = err })

	handler.ServeHTTP(failResp, req)
	assertErrorIs(tt, reported, errTestWrite)

	if failResp.writeHeaderCnt != 0 {
		tt.Fatalf("WriteHeader called %d times on write error, want 0", failResp.writeHeaderCnt)
	}

	if failResp.Header().Get("Content-Type") != expectedType {
		tt.Fatalf("content-type = %q, want %q", failResp.Header().Get("Content-Type"), expectedType)
	}
}

func assertHandlerResponse(
	tt *testing.T,
	reg *metrics.Registry,
	req *http.Request,
	expectedStatus int,
	expectedType, expectedBody string,
) {
	tt.Helper()

	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, req)

	if rec.Code != expectedStatus {
		tt.Fatalf("status = %d, want %d", rec.Code, expectedStatus)
	}

	if rec.Code == http.StatusMethodNotAllowed && rec.Header().Get("Allow") != expectedAllow {
		tt.Fatalf("allow = %q, want %q", rec.Header().Get("Allow"), expectedAllow)
	}

	if expectedType != "" && rec.Header().Get("Content-Type") != expectedType {
		tt.Fatalf("content-type = %q, want %q", rec.Header().Get("Content-Type"), expectedType)
	}

	if expectedStatus == http.StatusOK && rec.Body.String() != expectedBody {
		tt.Fatalf("body = %q, want %q", rec.Body.String(), expectedBody)
	}
}

func TestConcurrentUpdatesAndExport(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		workerCount    int
		iterationCount int
		checkFunc      func(tt *testing.T, workerCount, iterationCount int)
	}{
		{
			name:           "concurrent_counter_gauge_and_scrape",
			workerCount:    8,
			iterationCount: 200,
			checkFunc:      runConcurrentCounterAndGauge,
		},
		{
			name:           "concurrent_histogram_monotonic_buckets",
			workerCount:    8,
			iterationCount: 200,
			checkFunc:      runConcurrentHistogram,
		},
		{
			name:           "concurrent_same_new_series_creation",
			workerCount:    16,
			iterationCount: 100,
			checkFunc:      runConcurrentSameSeriesCreation,
		},
		{
			name:           "concurrent_distinct_series_creation",
			workerCount:    16,
			iterationCount: 50,
			checkFunc:      runConcurrentDistinctSeries,
		},
		{
			name:           "concurrent_creation_of_shared_series",
			workerCount:    16,
			iterationCount: 500,
			checkFunc:      runConcurrentSharedSeries,
		},
		{
			name:           "concurrent_registration_keeps_one_owner",
			workerCount:    8,
			iterationCount: 100,
			checkFunc:      runConcurrentRegistration,
		},
		{
			name:           "concurrent_histogram_sum",
			workerCount:    8,
			iterationCount: 2000,
			checkFunc:      runConcurrentHistogramSum,
		},
		{
			name:           "concurrent_histogram_has_no_phantom_observations",
			workerCount:    4,
			iterationCount: 500,
			checkFunc:      runConcurrentPhantomCheck,
		},
		{
			name:           "concurrent_delete_by_label_counts_each_series_once",
			workerCount:    4,
			iterationCount: 100,
			checkFunc:      runConcurrentDeleteByLabel,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			test.checkFunc(tt, test.workerCount, test.iterationCount)
		})
	}
}

func BenchmarkCounterInc(b *testing.B) {
	reg := metrics.NewRegistry()

	counter, err := reg.NewCounter("bench_counter", "Bench")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		counter.Inc()
	}
}

func BenchmarkCounterIncParallel(b *testing.B) {
	reg := metrics.NewRegistry()

	counter, err := reg.NewCounter("bench_counter_par", "Bench")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			counter.Inc()
		}
	})
}

func BenchmarkGaugeSet(b *testing.B) {
	reg := metrics.NewRegistry()

	gauge, err := reg.NewGauge("bench_gauge", "Bench")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		gauge.Set(42.5)
	}
}

func BenchmarkGaugeAddParallel(b *testing.B) {
	reg := metrics.NewRegistry()

	gauge, err := reg.NewGauge("bench_gauge_par", "Bench")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			gauge.Add(1)
		}
	})
}

func BenchmarkHistogramObserve(b *testing.B) {
	reg := metrics.NewRegistry()

	hist, err := reg.NewHistogram("bench_hist", "Bench", metrics.DefaultDurationBuckets())
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		hist.Observe(0.123)
	}
}

func BenchmarkHistogramObserveParallel(b *testing.B) {
	reg := metrics.NewRegistry()

	hist, err := reg.NewHistogram("bench_hist_par", "Bench", metrics.DefaultDurationBuckets())
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			hist.Observe(0.123)
		}
	})
}

func BenchmarkCounterVecWithSingleLabel(b *testing.B) {
	reg := metrics.NewRegistry()

	vec, err := reg.NewCounterVec("bench_vec_single", "Bench", "method")
	if err != nil {
		b.Fatal(err)
	}

	_, err = vec.With("GET")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		counter, withErr := vec.With("GET")
		if withErr != nil {
			b.Fatal(withErr)
		}

		counter.Inc()
	}
}

func BenchmarkCounterVecWithMultiLabel(b *testing.B) {
	reg := metrics.NewRegistry()

	vec, err := reg.NewCounterVec("bench_vec_multi", "Bench", "method", "status")
	if err != nil {
		b.Fatal(err)
	}

	_, err = vec.With("GET", "200")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		counter, withErr := vec.With("GET", "200")
		if withErr != nil {
			b.Fatal(withErr)
		}

		counter.Inc()
	}
}

func BenchmarkCounterVecWithMultiLabelParallel(b *testing.B) {
	reg := metrics.NewRegistry()

	vec, err := reg.NewCounterVec("bench_vec_multi_par", "Bench", "method", "status")
	if err != nil {
		b.Fatal(err)
	}

	_, err = vec.With("GET", "200")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			counter, withErr := vec.With("GET", "200")
			if withErr != nil {
				b.Error(withErr)

				return
			}

			counter.Inc()
		}
	})
}

func BenchmarkGaugeVecWith(b *testing.B) {
	reg := metrics.NewRegistry()

	vec, err := reg.NewGaugeVec("bench_gauge_vec", "Bench", "queue")
	if err != nil {
		b.Fatal(err)
	}

	_, err = vec.With("default")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		gauge, withErr := vec.With("default")
		if withErr != nil {
			b.Fatal(withErr)
		}

		gauge.Set(10)
	}
}

func BenchmarkHistogramVecWith(b *testing.B) {
	reg := metrics.NewRegistry()

	vec, err := reg.NewHistogramVec(
		"bench_hist_vec",
		"Bench",
		metrics.DefaultDurationBuckets(),
		"method",
		"route",
	)
	if err != nil {
		b.Fatal(err)
	}

	_, err = vec.With("GET", "/api/v1/items")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		hist, withErr := vec.With("GET", "/api/v1/items")
		if withErr != nil {
			b.Fatal(withErr)
		}

		hist.Observe(0.123)
	}
}

func BenchmarkWritePrometheus(b *testing.B) {
	reg := newBenchmarkRegistry(b)

	var buf bytes.Buffer

	err := reg.WritePrometheus(&buf)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		buf.Reset()

		writeErr := reg.WritePrometheus(&buf)
		if writeErr != nil {
			b.Fatal(writeErr)
		}
	}
}

func newBenchmarkRegistry(b *testing.B) *metrics.Registry {
	b.Helper()

	reg := metrics.NewRegistry()

	counterVec, err := reg.NewCounterVec("http_requests_total", "Total HTTP requests", "method", "status")
	if err != nil {
		b.Fatal(err)
	}

	gaugeVec, err := reg.NewGaugeVec("worker_in_flight", "Active worker jobs", "pool")
	if err != nil {
		b.Fatal(err)
	}

	histVec, err := reg.NewHistogramVec(
		"http_request_duration_seconds",
		"HTTP request latency",
		metrics.DefaultDurationBuckets(),
		"method",
		"route",
	)
	if err != nil {
		b.Fatal(err)
	}

	for idx := range 10 {
		code := strconv.Itoa(200 + idx)

		counter, withErr := counterVec.With("GET", code)
		if withErr != nil {
			b.Fatal(withErr)
		}

		counter.Add(uint64(idx + 1))
	}

	for idx := range 5 {
		pool := "pool_" + strconv.Itoa(idx)

		gauge, withErr := gaugeVec.With(pool)
		if withErr != nil {
			b.Fatal(withErr)
		}

		gauge.Set(float64(idx))

		hist, withErr := histVec.With("GET", "/api/"+pool)
		if withErr != nil {
			b.Fatal(withErr)
		}

		hist.Observe(0.05 * float64(idx+1))
	}

	return reg
}

func setupAllFamilyTypes(tt *testing.T, reg *metrics.Registry) {
	tt.Helper()

	mustCounterVec(tt, reg, "z_unused_cvec", "Skipped", "k")
	mustGaugeVec(tt, reg, "z_unused_gvec", "Skipped", "k")
	mustHistogramVec(tt, reg, "z_unused_hvec", "Skipped", []float64{1}, "k")

	mustHistogramSeries(tt, mustHistogramVec(tt, reg, "m6_hvec", "", []float64{1}, "k"), "v").Observe(0.25)
	mustHistogram(tt, reg, "m5_hist", "", []float64{1}).Observe(0.5)
	mustGaugeSeries(tt, mustGaugeVec(tt, reg, "m4_gvec", "", "k"), "v").Set(3)
	mustGauge(tt, reg, "m3_gauge", "").Set(2)
	mustCounterSeries(tt, mustCounterVec(tt, reg, "m2_cvec", "line1\nline2\\end", "path"), `/a"b\c`+"\nd").Inc()
	mustCounter(tt, reg, "m1_counter", "").Inc()
}

func runConcurrentCounterAndGauge(tt *testing.T, workerCount, iterationCount int) {
	tt.Helper()

	reg := metrics.NewRegistry()
	counter := mustCounter(tt, reg, "c_total", "Counter")
	counterVec := mustCounterVec(tt, reg, "cv_total", "CounterVec", "worker", "kind")
	gauge := mustGauge(tt, reg, "g_val", "Gauge")

	var wg sync.WaitGroup

	for workerID := range workerCount {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			runCounterGaugeWorker(tt, reg, counter, counterVec, gauge, id, iterationCount)
		}(workerID)
	}

	wg.Wait()

	total := workerCount * iterationCount
	output := scrapePrometheus(tt, reg)
	expectedCounter := "c_total " + strconv.Itoa(total)
	expectedGauge := "g_val " + strconv.Itoa(total)

	if !strings.Contains(output, expectedCounter) {
		tt.Fatalf("missing %q in:\n%s", expectedCounter, output)
	}

	if !strings.Contains(output, expectedGauge) {
		tt.Fatalf("missing %q in:\n%s", expectedGauge, output)
	}
}

func runCounterGaugeWorker(
	tt *testing.T,
	reg *metrics.Registry,
	counter *metrics.Counter,
	counterVec *metrics.CounterVec,
	gauge *metrics.Gauge,
	id, iterationCount int,
) {
	tt.Helper()

	labelID := strconv.Itoa(id)

	for step := range iterationCount {
		counter.Inc()
		gauge.Add(1)

		series, err := counterVec.With(labelID, "ok")
		if err != nil {
			tt.Errorf("unexpected With error: %v", err)

			return
		}

		series.Inc()

		if step%25 == 0 {
			var buf bytes.Buffer

			err = reg.WritePrometheus(&buf)
			if err != nil {
				tt.Errorf("unexpected scrape error: %v", err)

				return
			}
		}
	}
}

func runConcurrentHistogram(tt *testing.T, workerCount, iterationCount int) {
	tt.Helper()

	reg := metrics.NewRegistry()
	hist := mustHistogram(tt, reg, "h_sec", "Hist", metrics.DefaultDurationBuckets())
	handler := reg.Handler()

	var wg sync.WaitGroup

	for workerID := range workerCount {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			for step := range iterationCount {
				hist.Observe(float64((id+step)%12) * 0.1)

				if step%20 == 0 {
					req := httptest.NewRequestWithContext(tt.Context(), http.MethodGet, "/metrics", http.NoBody)
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, req)
					assertMonotonicBuckets(tt, rec.Body.String())
				}
			}
		}(workerID)
	}

	wg.Wait()

	output := scrapePrometheus(tt, reg)
	assertMonotonicBuckets(tt, output)

	expectedCount := "h_sec_count " + strconv.Itoa(workerCount*iterationCount)
	if !strings.Contains(output, expectedCount) {
		tt.Fatalf("missing %q in:\n%s", expectedCount, output)
	}
}

func runConcurrentSameSeriesCreation(tt *testing.T, workerCount, iterationCount int) {
	tt.Helper()

	reg := metrics.NewRegistry()
	vec := mustCounterVec(tt, reg, "shared_total", "", "method", "route")
	start := make(chan struct{})

	var wg sync.WaitGroup

	for range workerCount {
		wg.Go(func() {
			<-start

			for range iterationCount {
				series, err := vec.With("GET", "/shared")
				if err != nil {
					tt.Errorf("unexpected With error: %v", err)

					return
				}

				series.Inc()
			}
		})
	}

	close(start)
	wg.Wait()

	expected := "# TYPE shared_total counter\nshared_total{method=\"GET\",route=\"/shared\"} " +
		strconv.Itoa(workerCount*iterationCount) + "\n"
	assertPrometheusOutput(tt, reg, expected)
}

func assertMonotonicBuckets(tt *testing.T, output string) {
	tt.Helper()

	var prev uint64

	for line := range strings.SplitSeq(output, "\n") {
		if !strings.HasPrefix(line, "h_sec_bucket{") {
			continue
		}

		spaceIdx := strings.LastIndexByte(line, ' ')
		if spaceIdx < 0 {
			tt.Errorf("malformed bucket line: %q", line)

			return
		}

		val, err := strconv.ParseUint(line[spaceIdx+1:], 10, 64)
		if err != nil {
			tt.Errorf("invalid bucket count in %q: %v", line, err)

			return
		}

		if val < prev {
			tt.Errorf("non-monotonic bucket counts: %d < %d in:\n%s", val, prev, output)

			return
		}

		prev = val
	}
}

func registerCounterErr(name, help string) func(*metrics.Registry) error {
	return func(reg *metrics.Registry) error {
		_, err := reg.NewCounter(name, help)

		return err
	}
}

func registerCounterVecErr(name, help string, labels ...string) func(*metrics.Registry) error {
	return func(reg *metrics.Registry) error {
		_, err := reg.NewCounterVec(name, help, labels...)

		return err
	}
}

func registerGaugeErr(name, help string) func(*metrics.Registry) error {
	return func(reg *metrics.Registry) error {
		_, err := reg.NewGauge(name, help)

		return err
	}
}

func registerGaugeVecErr(name, help string, labels ...string) func(*metrics.Registry) error {
	return func(reg *metrics.Registry) error {
		_, err := reg.NewGaugeVec(name, help, labels...)

		return err
	}
}

func registerHistogramErr(name, help string, buckets []float64) func(*metrics.Registry) error {
	return func(reg *metrics.Registry) error {
		_, err := reg.NewHistogram(name, help, buckets)

		return err
	}
}

func registerHistogramVecErr(
	name, help string,
	buckets []float64,
	labels ...string,
) func(*metrics.Registry) error {
	return func(reg *metrics.Registry) error {
		_, err := reg.NewHistogramVec(name, help, buckets, labels...)

		return err
	}
}

func registerDuplicateCounter(reg *metrics.Registry) error {
	_, err := reg.NewCounter("dup_total", "First")
	if err != nil {
		return err
	}

	_, err = reg.NewCounter("dup_total", "Second")

	return err
}

func registerDuplicateCrossType(reg *metrics.Registry) error {
	_, err := reg.NewCounter("dup_metric", "Counter")
	if err != nil {
		return err
	}

	_, err = reg.NewGauge("dup_metric", "Gauge")

	return err
}

func registerCollisionHistThenCounter(histName, counterName string) func() error {
	return func() error {
		reg := metrics.NewRegistry()

		_, err := reg.NewHistogram(histName, "", []float64{0.1})
		if err != nil {
			return err
		}

		_, err = reg.NewCounter(counterName, "")

		return err
	}
}

func registerCollisionCounterThenHist(counterName, histName string) func() error {
	return func() error {
		reg := metrics.NewRegistry()

		_, err := reg.NewCounter(counterName, "")
		if err != nil {
			return err
		}

		_, err = reg.NewHistogram(histName, "", []float64{0.1})

		return err
	}
}

func registerCollisionGaugeThenHistVec(gaugeName, histName string) func() error {
	return func() error {
		reg := metrics.NewRegistry()

		_, err := reg.NewGauge(gaugeName, "")
		if err != nil {
			return err
		}

		_, err = reg.NewHistogramVec(histName, "", []float64{0.1}, "op")

		return err
	}
}

func mustCounter(tt *testing.T, reg *metrics.Registry, name, help string) *metrics.Counter {
	tt.Helper()

	counter, err := reg.NewCounter(name, help)
	if err != nil {
		tt.Fatalf("NewCounter(%q): %v", name, err)
	}

	return counter
}

func mustCounterVec(
	tt *testing.T,
	reg *metrics.Registry,
	name, help string,
	labels ...string,
) *metrics.CounterVec {
	tt.Helper()

	vec, err := reg.NewCounterVec(name, help, labels...)
	if err != nil {
		tt.Fatalf("NewCounterVec(%q): %v", name, err)
	}

	return vec
}

func mustCounterSeries(tt *testing.T, vec *metrics.CounterVec, values ...string) *metrics.Counter {
	tt.Helper()

	counter, err := vec.With(values...)
	if err != nil {
		tt.Fatalf("CounterVec.With(%v): %v", values, err)
	}

	return counter
}

func mustGauge(tt *testing.T, reg *metrics.Registry, name, help string) *metrics.Gauge {
	tt.Helper()

	gauge, err := reg.NewGauge(name, help)
	if err != nil {
		tt.Fatalf("NewGauge(%q): %v", name, err)
	}

	return gauge
}

func mustGaugeVec(
	tt *testing.T,
	reg *metrics.Registry,
	name, help string,
	labels ...string,
) *metrics.GaugeVec {
	tt.Helper()

	vec, err := reg.NewGaugeVec(name, help, labels...)
	if err != nil {
		tt.Fatalf("NewGaugeVec(%q): %v", name, err)
	}

	return vec
}

func mustGaugeSeries(tt *testing.T, vec *metrics.GaugeVec, values ...string) *metrics.Gauge {
	tt.Helper()

	gauge, err := vec.With(values...)
	if err != nil {
		tt.Fatalf("GaugeVec.With(%v): %v", values, err)
	}

	return gauge
}

func mustHistogram(
	tt *testing.T,
	reg *metrics.Registry,
	name, help string,
	buckets []float64,
) *metrics.Histogram {
	tt.Helper()

	hist, err := reg.NewHistogram(name, help, buckets)
	if err != nil {
		tt.Fatalf("NewHistogram(%q): %v", name, err)
	}

	return hist
}

func mustHistogramVec(
	tt *testing.T,
	reg *metrics.Registry,
	name, help string,
	buckets []float64,
	labels ...string,
) *metrics.HistogramVec {
	tt.Helper()

	vec, err := reg.NewHistogramVec(name, help, buckets, labels...)
	if err != nil {
		tt.Fatalf("NewHistogramVec(%q): %v", name, err)
	}

	return vec
}

func mustHistogramSeries(tt *testing.T, vec *metrics.HistogramVec, values ...string) *metrics.Histogram {
	tt.Helper()

	hist, err := vec.With(values...)
	if err != nil {
		tt.Fatalf("HistogramVec.With(%v): %v", values, err)
	}

	return hist
}

func assertErrorIs(tt *testing.T, err, target error) {
	tt.Helper()

	if target == nil {
		if err != nil {
			tt.Fatalf("unexpected error: %v", err)
		}

		return
	}

	if !errors.Is(err, target) {
		tt.Fatalf("err = %v, want %v", err, target)
	}
}

func scrapePrometheus(tt *testing.T, reg *metrics.Registry) string {
	tt.Helper()

	var buf bytes.Buffer

	err := reg.WritePrometheus(&buf)
	if err != nil {
		tt.Fatalf("WritePrometheus: %v", err)
	}

	return buf.String()
}

func assertPrometheusOutput(tt *testing.T, reg *metrics.Registry, expected string) {
	tt.Helper()

	got := scrapePrometheus(tt, reg)
	if got != expected {
		tt.Fatalf("prometheus output mismatch:\ngot:\n%s\nwant:\n%s", got, expected)
	}
}

func TestVecSeriesIdentity(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", 300)

	tests := []struct {
		name           string
		run            func(tt *testing.T, reg *metrics.Registry)
		expectedOutput string
	}{
		{
			name: "length_prefix_separates_short_and_long_values",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				vec := mustCounterVec(tt, reg, "key_total", "", "a", "b")
				mustCounterSeries(tt, vec, "ab", "c").Inc()
				mustCounterSeries(tt, vec, "a", "bc").Add(2)
				mustCounterSeries(tt, vec, long+"y", "z").Add(3)
				mustCounterSeries(tt, vec, long, "yz").Add(4)
			},
			expectedOutput: "# TYPE key_total counter\n" +
				"key_total{a=\"a\",b=\"bc\"} 2\n" +
				"key_total{a=\"ab\",b=\"c\"} 1\n" +
				"key_total{a=\"" + long + "\",b=\"yz\"} 4\n" +
				"key_total{a=\"" + long + "y\",b=\"z\"} 3\n",
		},
		{
			name: "invalid_utf8_value_is_rejected",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				vec := mustCounterVec(tt, reg, "path_total", "", "path")
				mustCounterSeries(tt, vec, "/ok").Inc()

				_, err := vec.With("/\xff")
				assertErrorIs(tt, err, metrics.ErrInvalidLabelValue)
			},
			expectedOutput: "# TYPE path_total counter\npath_total{path=\"/ok\"} 1\n",
		},
		{
			name: "series_owns_label_memory",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				vec := mustCounterVec(tt, reg, "owned_total", "", "method")
				reused := []byte("GET")

				mustCounterSeries(tt, vec, unsafe.String(unsafe.SliceData(reused), len(reused))).Inc()
				copy(reused, "PUT")
				mustCounterSeries(tt, vec, "GET").Inc()
			},
			expectedOutput: "# TYPE owned_total counter\nowned_total{method=\"GET\"} 2\n",
		},
		{
			name: "registration_owns_label_names_and_buckets",
			run: func(tt *testing.T, reg *metrics.Registry) {
				tt.Helper()

				names := []string{"op"}
				buckets := []float64{1}
				vec := mustHistogramVec(tt, reg, "input_seconds", "", buckets, names...)

				names[0] = "broken"
				buckets[0] = 99

				mustHistogramSeries(tt, vec, "read").Observe(2)
			},
			expectedOutput: "# TYPE input_seconds histogram\n" +
				"input_seconds_bucket{op=\"read\",le=\"1\"} 0\n" +
				"input_seconds_bucket{op=\"read\",le=\"+Inf\"} 1\n" +
				"input_seconds_sum{op=\"read\"} 2\n" +
				"input_seconds_count{op=\"read\"} 1\n",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			test.run(tt, reg)
			assertPrometheusOutput(tt, reg, test.expectedOutput)
		})
	}
}

func TestHistogramIgnoresNonFiniteValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value float64
	}{
		{name: "nan", value: math.NaN()},
		{name: "positive_infinity", value: math.Inf(1)},
		{name: "negative_infinity", value: math.Inf(-1)},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			hist := mustHistogram(tt, reg, "size", "", []float64{1})

			hist.Observe(0.5)
			hist.Observe(test.value)

			assertPrometheusOutput(tt, reg, "# TYPE size histogram\n"+
				"size_bucket{le=\"1\"} 1\nsize_bucket{le=\"+Inf\"} 1\nsize_sum 0.5\nsize_count 1\n")

			var unregistered metrics.Histogram

			unregistered.Observe(test.value)
			unregistered.Observe(1)
		})
	}
}

func TestVecDelete(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		remove         func(vec *metrics.CounterVec) (deletedCount int, err error)
		expectedCount  int
		expectedErr    error
		expectedOutput string
	}{
		{
			name:           "delete_removes_one_series",
			remove:         deleteSeries("a.csv", "size"),
			expectedCount:  1,
			expectedOutput: "files_total{file=\"a.csv\",reason=\"type\"} 1\nfiles_total{file=\"b.csv\",reason=\"size\"} 1\n",
		},
		{
			name:          "delete_unknown_series_changes_nothing",
			remove:        deleteSeries("c.csv", "size"),
			expectedCount: 0,
			expectedOutput: "files_total{file=\"a.csv\",reason=\"size\"} 1\n" +
				"files_total{file=\"a.csv\",reason=\"type\"} 1\nfiles_total{file=\"b.csv\",reason=\"size\"} 1\n",
		},
		{
			name: "delete_by_label_removes_every_match",
			remove: func(vec *metrics.CounterVec) (deletedCount int, err error) {
				return vec.DeleteByLabel("file", "a.csv")
			},
			expectedCount:  2,
			expectedOutput: "files_total{file=\"b.csv\",reason=\"size\"} 1\n",
		},
		{
			name: "delete_by_unknown_label_is_an_error",
			remove: func(vec *metrics.CounterVec) (deletedCount int, err error) {
				return vec.DeleteByLabel("missing", "a.csv")
			},
			expectedErr: metrics.ErrInvalidLabel,
			expectedOutput: "files_total{file=\"a.csv\",reason=\"size\"} 1\n" +
				"files_total{file=\"a.csv\",reason=\"type\"} 1\nfiles_total{file=\"b.csv\",reason=\"size\"} 1\n",
		},
		{
			name:        "delete_with_wrong_label_count_is_an_error",
			remove:      deleteSeries("a.csv"),
			expectedErr: metrics.ErrLabelCount,
			expectedOutput: "files_total{file=\"a.csv\",reason=\"size\"} 1\n" +
				"files_total{file=\"a.csv\",reason=\"type\"} 1\nfiles_total{file=\"b.csv\",reason=\"size\"} 1\n",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			vec := mustCounterVec(tt, reg, "files_total", "", "file", "reason")

			for _, values := range [][]string{{"a.csv", "size"}, {"a.csv", "type"}, {"b.csv", "size"}} {
				mustCounterSeries(tt, vec, values...).Inc()
			}

			deletedCount, err := test.remove(vec)
			assertErrorIs(tt, err, test.expectedErr)

			if deletedCount != test.expectedCount {
				tt.Fatalf("deleted = %d, want %d", deletedCount, test.expectedCount)
			}

			assertPrometheusOutput(tt, reg, "# TYPE files_total counter\n"+test.expectedOutput)
		})
	}
}

func deleteSeries(values ...string) func(vec *metrics.CounterVec) (deletedCount int, err error) {
	return func(vec *metrics.CounterVec) (deletedCount int, err error) {
		isDeleted, err := vec.Delete(values...)
		if isDeleted {
			deletedCount = 1
		}

		return deletedCount, err
	}
}

func TestDeletedSeriesRestartsFromZero(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		values []string
	}{
		{name: "single_label", values: []string{"a"}},
		{name: "several_labels", values: []string{"a", "b"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			reg := metrics.NewRegistry()
			vec := mustCounterVec(tt, reg, "restart_total", "", []string{"x", "y"}[:len(test.values)]...)

			stale := mustCounterSeries(tt, vec, test.values...)
			stale.Add(5)

			isDeleted, err := vec.Delete(test.values...)
			assertErrorIs(tt, err, nil)

			if isDeleted {
				stale.Inc()
				mustCounterSeries(tt, vec, test.values...).Inc()

				output := scrapePrometheus(tt, reg)
				if strings.HasSuffix(output, "} 1\n") {
					return
				}

				tt.Fatalf("recreated series must start from zero:\n%s", output)
			}

			tt.Fatal("existing series was not deleted")
		})
	}
}

func TestOperationRecord(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		recordErr      error
		expectedOutput string
	}{
		{
			name:      "nil_error_is_success",
			recordErr: nil,
			expectedOutput: "" +
				"load_duration_seconds_bucket{result=\"error\",le=\"1\"} 0\n" +
				"load_duration_seconds_bucket{result=\"error\",le=\"+Inf\"} 0\n" +
				"load_duration_seconds_sum{result=\"error\"} 0\n" +
				"load_duration_seconds_count{result=\"error\"} 0\n" +
				"load_duration_seconds_bucket{result=\"success\",le=\"1\"} 1\n" +
				"load_duration_seconds_bucket{result=\"success\",le=\"+Inf\"} 1\n" +
				"load_duration_seconds_sum{result=\"success\"} 0.25\n" +
				"load_duration_seconds_count{result=\"success\"} 1\n",
		},
		{
			name:      "error_keeps_its_duration",
			recordErr: errTestWrite,
			expectedOutput: "" +
				"load_duration_seconds_bucket{result=\"error\",le=\"1\"} 1\n" +
				"load_duration_seconds_bucket{result=\"error\",le=\"+Inf\"} 1\n" +
				"load_duration_seconds_sum{result=\"error\"} 0.25\n" +
				"load_duration_seconds_count{result=\"error\"} 1\n" +
				"load_duration_seconds_bucket{result=\"success\",le=\"1\"} 0\n" +
				"load_duration_seconds_bucket{result=\"success\",le=\"+Inf\"} 0\n" +
				"load_duration_seconds_sum{result=\"success\"} 0\n" +
				"load_duration_seconds_count{result=\"success\"} 0\n",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			synctest.Test(tt, func(st *testing.T) {
				reg := metrics.NewRegistry()
				operation := metrics.Must(reg.NewOperation("load", "", []float64{1}))
				startTime := time.Now()

				time.Sleep(250 * time.Millisecond)
				operation.Record(startTime, test.recordErr)

				assertPrometheusOutput(st, reg, "# TYPE load_duration_seconds histogram\n"+test.expectedOutput)
			})
		})
	}
}

func TestMust(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		metricName  string
		expectedErr error
	}{
		{name: "returns_registered_metric", metricName: "ok_total", expectedErr: nil},
		{name: "panics_with_registration_error", metricName: "bad-name", expectedErr: metrics.ErrInvalidName},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			defer func() {
				recovered, _ := recover().(error)
				assertErrorIs(tt, recovered, test.expectedErr)
			}()

			metrics.Must(metrics.NewRegistry().NewCounter(test.metricName, "")).Inc()
		})
	}
}

func TestErrorsNameMetricAndLabel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		run      func() error
		expected metrics.MetricError
		text     string
	}{
		{
			name:     "histogram_collision_names_the_taken_series",
			run:      registerCollisionCounterThenHist("dur_count", "dur"),
			expected: metrics.MetricError{Metric: "dur_count"},
			text:     "metric \"dur_count\"\nduplicate metric name",
		},
		{
			name: "invalid_label_names_metric_and_label",
			run: func() error {
				return registerCounterVecErr("req_total", "", "bad-label")(metrics.NewRegistry())
			},
			expected: metrics.MetricError{Metric: "req_total", Label: "bad-label"},
			text:     "metric \"req_total\", label \"bad-label\"\ninvalid label name",
		},
		{
			name: "invalid_value_names_its_label",
			run: func() error {
				vec := metrics.Must(metrics.NewRegistry().NewCounterVec("req_total", "", "method", "path"))
				_, err := vec.With("GET", "\xff")

				return err
			},
			expected: metrics.MetricError{Metric: "req_total", Label: "path"},
			text:     "metric \"req_total\", label \"path\"\ninvalid label value",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			err := test.run()
			metricErr, isMatched := errors.AsType[metrics.MetricError](err)

			if isMatched && metricErr == test.expected {
				if err.Error() == test.text {
					return
				}

				tt.Fatalf("text = %q, want %q", err.Error(), test.text)
			}

			tt.Fatalf("err = %v, want context %+v", err, test.expected)
		})
	}
}

func countConcurrently(
	tt *testing.T,
	vec *metrics.CounterVec,
	workerCount, iterationCount int,
	buildValues func(workerID, step int) (values []string),
) {
	tt.Helper()

	start := make(chan struct{})

	var wg sync.WaitGroup

	for workerID := range workerCount {
		wg.Go(func() {
			<-start

			for step := range iterationCount {
				series, err := vec.With(buildValues(workerID, step)...)
				if err != nil {
					tt.Errorf("unexpected With error: %v", err)

					return
				}

				series.Inc()
			}
		})
	}

	close(start)
	wg.Wait()
}

func runConcurrentSharedSeries(tt *testing.T, workerCount, iterationCount int) {
	tt.Helper()

	reg := metrics.NewRegistry()
	vec := mustCounterVec(tt, reg, "raced_total", "", "step", "kind")

	for step := range iterationCount {
		countConcurrently(tt, vec, workerCount, 1, func(_, _ int) (values []string) {
			return []string{strconv.Itoa(step), "shared"}
		})
	}

	completeCount := strings.Count(scrapePrometheus(tt, reg), "} "+strconv.Itoa(workerCount)+"\n")
	if completeCount != iterationCount {
		tt.Fatalf("series with all increments = %d, want %d", completeCount, iterationCount)
	}
}

func runConcurrentRegistration(tt *testing.T, workerCount, iterationCount int) {
	tt.Helper()

	reg := metrics.NewRegistry()

	var (
		wg              sync.WaitGroup
		registeredCount atomic.Int64
	)

	for range workerCount {
		wg.Go(func() {
			for step := range iterationCount {
				_, err := reg.NewCounter("step_"+strconv.Itoa(step), "")
				if err == nil {
					registeredCount.Add(1)
				}
			}
		})
	}

	wg.Wait()

	exportedCount := strings.Count(scrapePrometheus(tt, reg), "# TYPE ")
	if registeredCount.Load() != int64(iterationCount) || exportedCount != iterationCount {
		tt.Fatalf("registered = %d, exported = %d, want %d", registeredCount.Load(), exportedCount, iterationCount)
	}
}

func runConcurrentDistinctSeries(tt *testing.T, workerCount, iterationCount int) {
	tt.Helper()

	reg := metrics.NewRegistry()
	vec := mustCounterVec(tt, reg, "distinct_total", "", "worker", "step")

	countConcurrently(tt, vec, workerCount, iterationCount, func(workerID, step int) (values []string) {
		return []string{strconv.Itoa(workerID), strconv.Itoa(step)}
	})

	seriesCount := strings.Count(scrapePrometheus(tt, reg), "} 1\n")
	if seriesCount != workerCount*iterationCount {
		tt.Fatalf("exported series = %d, want %d", seriesCount, workerCount*iterationCount)
	}
}

func runConcurrentHistogramSum(tt *testing.T, workerCount, iterationCount int) {
	tt.Helper()

	reg := metrics.NewRegistry()
	hist := mustHistogram(tt, reg, "sum_seconds", "", []float64{1})

	var wg sync.WaitGroup

	for range workerCount {
		wg.Go(func() {
			for range iterationCount {
				hist.Observe(0.5)
			}
		})
	}

	wg.Wait()

	output := scrapePrometheus(tt, reg)
	expectedSum := "sum_seconds_sum " + strconv.Itoa(workerCount*iterationCount/2) + "\n"

	if strings.Contains(output, expectedSum) {
		return
	}

	tt.Fatalf("missing %q in:\n%s", expectedSum, output)
}

func runConcurrentPhantomCheck(tt *testing.T, workerCount, iterationCount int) {
	tt.Helper()

	reg := metrics.NewRegistry()
	hist := mustHistogram(tt, reg, "fast_seconds", "", metrics.DefaultDurationBuckets())
	stop := make(chan struct{})

	var wg sync.WaitGroup

	defer wg.Wait()
	defer close(stop)

	for range workerCount {
		wg.Go(func() { observeUntilStopped(hist, stop) })
	}

	phantomCount := 0

	for range iterationCount {
		output := scrapePrometheus(tt, reg)

		if findSample(output, `fast_seconds_bucket{le="10"} `) != findSample(output, `fast_seconds_bucket{le="+Inf"} `) {
			phantomCount++
		}
	}

	if phantomCount > 0 {
		tt.Fatalf("%d of %d scrapes report values above 10, observed only 0.001", phantomCount, iterationCount)
	}
}

func runConcurrentDeleteByLabel(tt *testing.T, workerCount, iterationCount int) {
	tt.Helper()

	const roundCount = 10

	for range roundCount {
		runConcurrentDeleteByLabelRound(tt, workerCount, iterationCount)
	}
}

func runConcurrentDeleteByLabelRound(tt *testing.T, workerCount, seriesCount int) {
	tt.Helper()

	reg := metrics.NewRegistry()
	vec := mustCounterVec(tt, reg, "delete_race_total", "", "group", "id")

	mustCounterSeries(tt, vec, "keep", "0").Inc()

	for step := range seriesCount {
		mustCounterSeries(tt, vec, "target", strconv.Itoa(step)).Inc()
	}

	var (
		wg           sync.WaitGroup
		deletedTotal atomic.Int64
	)

	start := make(chan struct{})

	for range workerCount {
		wg.Go(func() {
			<-start

			deletedCount, err := vec.DeleteByLabel("group", "target")
			if err != nil {
				tt.Errorf("unexpected DeleteByLabel error: %v", err)

				return
			}

			deletedTotal.Add(int64(deletedCount))
		})
	}

	close(start)
	wg.Wait()

	if deletedTotal.Load() != int64(seriesCount) {
		tt.Fatalf("deleted total = %d, want %d", deletedTotal.Load(), seriesCount)
	}

	expected := "# TYPE delete_race_total counter\ndelete_race_total{group=\"keep\",id=\"0\"} 1\n"
	assertPrometheusOutput(tt, reg, expected)
}

func observeUntilStopped(hist *metrics.Histogram, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return

		default:
			hist.Observe(0.001)
		}
	}
}

func findSample(output, prefix string) (value string) {
	_, rest, _ := strings.Cut(output, prefix)

	value, _, _ = strings.Cut(rest, "\n")

	return value
}

const (
	testPushInterval = 10 * time.Second
	testPushTimeout  = 5 * time.Second
	testPushURL      = "http://gateway.test"
	testPushGroupURL = testPushURL + "/metrics/job/app/instance/one"
)

type testGatewayRequest struct {
	method      string
	url         string
	contentType string
	body        string
}

type testGateway struct {
	mx          sync.Mutex
	delay       time.Duration
	status      int
	requests    []testGatewayRequest
	reported    []error
	closedCount int
}

type testReply struct {
	io.Reader
	countClose func()
}

func (r testReply) Close() error {
	r.countClose()

	return nil
}

func (g *testGateway) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}

	timer := time.NewTimer(g.delay)
	defer timer.Stop()

	select {
	case <-timer.C:
	case <-req.Context().Done():
		return nil, context.Cause(req.Context())
	}

	g.mx.Lock()
	defer g.mx.Unlock()

	g.requests = append(g.requests, testGatewayRequest{
		method:      req.Method,
		url:         req.URL.String(),
		contentType: req.Header.Get("Content-Type"),
		body:        string(body),
	})

	return &http.Response{
		StatusCode: g.status,
		Body:       testReply{Reader: strings.NewReader("reply\n"), countClose: g.countClose},
	}, nil
}

func (g *testGateway) countClose() {
	g.mx.Lock()
	defer g.mx.Unlock()

	g.closedCount++
}

func (g *testGateway) reportError(_ context.Context, err error) {
	g.mx.Lock()
	defer g.mx.Unlock()

	g.reported = append(g.reported, err)
}

func (g *testGateway) assertRequests(tt *testing.T, expected ...testGatewayRequest) {
	tt.Helper()

	g.mx.Lock()
	defer g.mx.Unlock()

	if g.closedCount != len(g.requests) {
		tt.Fatalf("closed replies = %d, want %d", g.closedCount, len(g.requests))
	}

	if slices.Equal(g.requests, expected) {
		return
	}

	tt.Fatalf("requests:\ngot  %q\nwant %q", g.requests, expected)
}

func newTestPushConfig(gateway *testGateway) (config metrics.PushConfig) {
	return metrics.PushConfig{
		URL:         testPushURL,
		Job:         "app",
		Grouping:    map[string]string{"instance": "one"},
		Interval:    testPushInterval,
		Timeout:     testPushTimeout,
		Client:      &http.Client{Transport: gateway},
		ReportError: gateway.reportError,
	}
}

func expectPush(value string) (expected testGatewayRequest) {
	return testGatewayRequest{
		method:      http.MethodPut,
		url:         testPushGroupURL,
		contentType: expectedContentType,
		body:        "# TYPE jobs_total counter\njobs_total " + value + "\n",
	}
}

func TestPusherLifecycle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		adjust func(gateway *testGateway, config *metrics.PushConfig)
		run    func(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, jobs *metrics.Counter)
	}{
		{name: "pushes_on_every_tick_and_once_on_shutdown", run: runPushOnEveryTick},
		{
			name:   "shutdown_waits_for_push_in_flight",
			adjust: func(gateway *testGateway, _ *metrics.PushConfig) { gateway.delay = 3 * time.Second },
			run:    runShutdownDuringPush,
		},
		{
			name:   "shutdown_gives_up_at_its_deadline",
			adjust: func(gateway *testGateway, _ *metrics.PushConfig) { gateway.delay = 4 * time.Second },
			run:    runShutdownDeadline,
		},
		{
			name:   "slow_receiver_is_cut_by_timeout",
			adjust: func(gateway *testGateway, _ *metrics.PushConfig) { gateway.delay = 2 * testPushTimeout },
			run:    runSlowReceiver,
		},
		{
			name:   "background_errors_are_reported_and_pushing_continues",
			adjust: func(gateway *testGateway, _ *metrics.PushConfig) { gateway.status = http.StatusBadRequest },
			run:    runBackgroundErrors,
		},
		{
			name:   "group_is_deleted_on_shutdown",
			adjust: func(_ *testGateway, config *metrics.PushConfig) { config.IsGroupDeletedOnShutdown = true },
			run:    runGroupDeletion,
		},
		{
			name: "zero_interval_pushes_only_on_demand",
			adjust: func(_ *testGateway, config *metrics.PushConfig) {
				config.Interval = 0
				config.ReportError = nil
			},
			run: runPushOnDemand,
		},
		{
			name:   "failed_shutdown_can_be_retried",
			adjust: func(gateway *testGateway, _ *metrics.PushConfig) { gateway.status = http.StatusServiceUnavailable },
			run:    runShutdownRetry,
		},
		{
			name:   "slow_receiver_does_not_prolong_shutdown",
			adjust: func(gateway *testGateway, _ *metrics.PushConfig) { gateway.delay = 4 * time.Second },
			run:    runShutdownWithPendingTick,
		},
		{
			name: "repeated_shutdown_pushes_once",
			run:  runRepeatedShutdown,
		},
		{
			name: "shutdown_after_stop_with_canceled_context_reports_request_error",
			adjust: func(gateway *testGateway, config *metrics.PushConfig) {
				gateway.delay = time.Second
				config.Interval = 0
				config.ReportError = nil
			},
			run: runShutdownCanceledAfterStop,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			synctest.Test(tt, func(st *testing.T) {
				gateway := &testGateway{status: http.StatusOK}
				config := newTestPushConfig(gateway)

				if test.adjust != nil {
					test.adjust(gateway, &config)
				}

				reg := metrics.NewRegistry()
				jobs := mustCounter(st, reg, "jobs_total", "")
				ctx, cancel := context.WithCancel(st.Context())
				pusher, err := metrics.NewPusher(ctx, reg, config)
				assertErrorIs(st, err, nil)

				cancel()
				jobs.Inc()
				test.run(st, gateway, pusher, jobs)
			})
		})
	}
}

func runPushOnEveryTick(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, jobs *metrics.Counter) {
	st.Helper()

	time.Sleep(2*testPushInterval + time.Second)
	gateway.assertRequests(st, expectPush("1"), expectPush("1"))

	jobs.Inc()
	assertErrorIs(st, pusher.OnShutdown(st.Context()), nil)

	time.Sleep(2 * testPushInterval)
	gateway.assertRequests(st, expectPush("1"), expectPush("1"), expectPush("2"))
}

func runShutdownDuringPush(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, jobs *metrics.Counter) {
	st.Helper()

	time.Sleep(testPushInterval + time.Second)
	jobs.Inc()

	assertErrorIs(st, pusher.OnShutdown(st.Context()), nil)
	gateway.assertRequests(st, expectPush("1"), expectPush("2"))
}

func runShutdownDeadline(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, _ *metrics.Counter) {
	st.Helper()

	time.Sleep(testPushInterval + time.Second)

	ctx, cancel := context.WithTimeout(st.Context(), time.Second)
	defer cancel()

	err := pusher.OnShutdown(ctx)
	assertErrorIs(st, err, metrics.ErrPushNotStopped)
	assertErrorIs(st, err, context.DeadlineExceeded)

	time.Sleep(testPushTimeout)
	gateway.assertRequests(st, expectPush("1"))
}

func runSlowReceiver(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, _ *metrics.Counter) {
	st.Helper()

	time.Sleep(testPushInterval + testPushTimeout + time.Second)
	assertErrorIs(st, pusher.OnShutdown(st.Context()), context.DeadlineExceeded)
	gateway.assertRequests(st)

	if len(gateway.reported) != 1 || !errors.Is(gateway.reported[0], context.DeadlineExceeded) {
		st.Fatalf("reported errors = %v, want one timeout", gateway.reported)
	}
}

func runBackgroundErrors(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, _ *metrics.Counter) {
	st.Helper()

	time.Sleep(2*testPushInterval + time.Second)

	err := pusher.OnShutdown(st.Context())
	assertErrorIs(st, err, metrics.ErrPushRequest)
	gateway.assertRequests(st, expectPush("1"), expectPush("1"), expectPush("1"))

	expected := metrics.PushStatusError{StatusCode: http.StatusBadRequest, Reply: "reply\n"}

	if len(gateway.reported) != 2 {
		st.Fatalf("reported errors = %v, want 2", gateway.reported)
	}

	for _, reported := range append(gateway.reported, err) {
		assertPushStatusError(st, reported, expected)
	}
}

func assertPushStatusError(st *testing.T, err error, expected metrics.PushStatusError) {
	st.Helper()

	statusErr, isMatched := errors.AsType[metrics.PushStatusError](err)
	if isMatched && statusErr == expected {
		if err.Error() == "push request failed\nstatus 400: \"reply\"" {
			return
		}

		st.Fatalf("unexpected text: %q", err.Error())
	}

	st.Fatalf("reported = %v, want %v", err, expected)
}

func runGroupDeletion(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, _ *metrics.Counter) {
	st.Helper()

	assertErrorIs(st, pusher.OnShutdown(st.Context()), nil)
	gateway.assertRequests(st, testGatewayRequest{
		method:      http.MethodDelete,
		url:         testPushGroupURL,
		contentType: expectedContentType,
	})
}

func runPushOnDemand(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, jobs *metrics.Counter) {
	st.Helper()

	time.Sleep(10 * testPushInterval)
	gateway.assertRequests(st)

	assertErrorIs(st, pusher.Push(st.Context()), nil)
	jobs.Inc()
	assertErrorIs(st, pusher.OnShutdown(st.Context()), nil)
	gateway.assertRequests(st, expectPush("1"), expectPush("2"))
}

func runRepeatedShutdown(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, jobs *metrics.Counter) {
	st.Helper()

	assertErrorIs(st, pusher.OnShutdown(st.Context()), nil)
	jobs.Inc()
	assertErrorIs(st, pusher.OnShutdown(st.Context()), nil)
	gateway.assertRequests(st, expectPush("1"))
}

func runShutdownRetry(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, jobs *metrics.Counter) {
	st.Helper()

	assertErrorIs(st, pusher.OnShutdown(st.Context()), metrics.ErrPushRequest)

	gateway.status = http.StatusOK

	jobs.Inc()
	assertErrorIs(st, pusher.OnShutdown(st.Context()), nil)
	assertErrorIs(st, pusher.OnShutdown(st.Context()), nil)
	gateway.assertRequests(st, expectPush("1"), expectPush("2"))
}

func runShutdownWithPendingTick(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, _ *metrics.Counter) {
	st.Helper()

	const (
		attemptCount = 20
		pushInterval = time.Second
	)

	assertErrorIs(st, pusher.OnShutdown(st.Context()), nil)

	config := newTestPushConfig(gateway)

	config.Interval = pushInterval

	for range attemptCount {
		next, err := metrics.NewPusher(st.Context(), metrics.NewRegistry(), config)
		if err != nil {
			st.Fatalf("NewPusher: %v", err)
		}

		time.Sleep(pushInterval + pushInterval/2)

		startTime := time.Now()

		assertErrorIs(st, next.OnShutdown(st.Context()), nil)

		if time.Since(startTime) > 2*testPushTimeout {
			st.Fatalf("shutdown took %v, want at most two timeouts", time.Since(startTime))
		}
	}
}

func runShutdownCanceledAfterStop(st *testing.T, gateway *testGateway, pusher *metrics.Pusher, _ *metrics.Counter) {
	st.Helper()

	const attemptCount = 20

	ctx, cancel := context.WithCancel(st.Context())
	cancel()

	assertCanceledPush := func(target *metrics.Pusher) {
		err := target.OnShutdown(ctx)
		assertErrorIs(st, err, metrics.ErrPushRequest)
		assertErrorIs(st, err, context.Canceled)

		if errors.Is(err, metrics.ErrPushNotStopped) {
			st.Fatalf("already stopped pusher returned ErrPushNotStopped: %v", err)
		}
	}

	assertCanceledPush(pusher)

	config := newTestPushConfig(gateway)

	config.Interval = 0
	config.ReportError = nil

	for range attemptCount {
		next, err := metrics.NewPusher(st.Context(), metrics.NewRegistry(), config)
		if err != nil {
			st.Fatalf("NewPusher: %v", err)
		}

		assertCanceledPush(next)
	}
}

func registerOperationErr(name, help string, buckets []float64) func(*metrics.Registry) error {
	return func(reg *metrics.Registry) error {
		_, err := reg.NewOperation(name, help, buckets)

		return err
	}
}

func TestPusherGroupURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		baseURL     string
		grouping    map[string]string
		expectedURL string
	}{
		{name: "job_only", baseURL: testPushURL, expectedURL: "/metrics/job/app"},
		{
			name:        "grouping_is_sorted",
			baseURL:     testPushURL,
			grouping:    map[string]string{"zone": "a", "instance": "one"},
			expectedURL: "/metrics/job/app/instance/one/zone/a",
		},
		{
			name:        "base_path_and_query_are_kept",
			baseURL:     testPushURL + "/api/v1/import/prometheus/?extra_label=env%3Dhome",
			expectedURL: "/api/v1/import/prometheus/metrics/job/app?extra_label=env%3Dhome",
		},
		{
			name:        "special_characters_are_escaped",
			baseURL:     testPushURL,
			grouping:    map[string]string{"instance": "a b%?"},
			expectedURL: "/metrics/job/app/instance/a%20b%25%3F",
		},
		{
			name:        "slash_is_sent_as_base64",
			baseURL:     testPushURL,
			grouping:    map[string]string{"instance": "a/b"},
			expectedURL: "/metrics/job/app/instance@base64/YS9i",
		},
		{
			name:        "empty_value_is_sent_as_padding",
			baseURL:     testPushURL,
			grouping:    map[string]string{"instance": ""},
			expectedURL: "/metrics/job/app/instance@base64/=",
		},
		{
			name:        "dots_do_not_climb_up_the_path",
			baseURL:     testPushURL,
			grouping:    map[string]string{"instance": ".."},
			expectedURL: "/metrics/job/app/instance@base64/Li4",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			gateway := &testGateway{status: http.StatusNoContent}
			config := newTestPushConfig(gateway)

			config.URL = test.baseURL
			config.Grouping = test.grouping
			config.Interval = 0

			pusher, err := metrics.NewPusher(tt.Context(), metrics.NewRegistry(), config)
			assertErrorIs(tt, err, nil)
			assertErrorIs(tt, pusher.Push(tt.Context()), nil)
			gateway.assertRequests(tt, testGatewayRequest{
				method:      http.MethodPut,
				url:         testPushURL + test.expectedURL,
				contentType: expectedContentType,
			})
		})
	}
}

func TestPusherConfigValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		spoil    func(config *metrics.PushConfig)
		expected metrics.PushConfigError
	}{
		{
			name:     "empty_job",
			spoil:    func(config *metrics.PushConfig) { config.Job = "" },
			expected: metrics.PushConfigError{Field: "Job"},
		},
		{
			name:     "negative_interval",
			spoil:    func(config *metrics.PushConfig) { config.Interval = -1 },
			expected: metrics.PushConfigError{Field: "Interval"},
		},
		{
			name:     "missing_timeout",
			spoil:    func(config *metrics.PushConfig) { config.Timeout = 0 },
			expected: metrics.PushConfigError{Field: "Timeout"},
		},
		{
			name:     "background_push_without_error_report",
			spoil:    func(config *metrics.PushConfig) { config.ReportError = nil },
			expected: metrics.PushConfigError{Field: "ReportError"},
		},
		{
			name:     "job_inside_grouping",
			spoil:    func(config *metrics.PushConfig) { config.Grouping = map[string]string{"job": "x"} },
			expected: metrics.PushConfigError{Field: "Grouping", Label: "job"},
		},
		{
			name:     "bucket_label_inside_grouping",
			spoil:    func(config *metrics.PushConfig) { config.Grouping = map[string]string{"le": "x"} },
			expected: metrics.PushConfigError{Field: "Grouping", Label: "le"},
		},
		{
			name:     "invalid_grouping_label",
			spoil:    func(config *metrics.PushConfig) { config.Grouping = map[string]string{"bad-label": "x"} },
			expected: metrics.PushConfigError{Field: "Grouping", Label: "bad-label"},
		},
		{
			name:     "url_without_scheme",
			spoil:    func(config *metrics.PushConfig) { config.URL = "gateway.test:9091" },
			expected: metrics.PushConfigError{Field: "URL"},
		},
		{
			name:     "broken_url_does_not_leak_password",
			spoil:    func(config *metrics.PushConfig) { config.URL = "http://user:secret@gateway.test:port" },
			expected: metrics.PushConfigError{Field: "URL"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			config := newTestPushConfig(&testGateway{})
			test.spoil(&config)

			_, err := metrics.NewPusher(tt.Context(), metrics.NewRegistry(), config)
			assertErrorIs(tt, err, metrics.ErrInvalidPushConfig)

			if strings.Contains(err.Error(), "secret") {
				tt.Fatalf("err = %v leaked password", err)
			}

			configErr, isMatched := errors.AsType[metrics.PushConfigError](err)
			if isMatched && configErr == test.expected {
				return
			}

			tt.Fatalf("err = %v, want %+v", err, test.expected)
		})
	}
}

func TestPusherReceiverStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		status     int
		isRejected bool
	}{
		{name: "ok", status: http.StatusOK, isRejected: false},
		{name: "accepted", status: http.StatusAccepted, isRejected: false},
		{name: "no_content", status: http.StatusNoContent, isRejected: false},
		{name: "not_modified", status: http.StatusNotModified, isRejected: true},
		{name: "bad_request", status: http.StatusBadRequest, isRejected: true},
		{name: "unavailable", status: http.StatusServiceUnavailable, isRejected: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(resp http.ResponseWriter, _ *http.Request) {
				resp.WriteHeader(test.status)
			}))
			defer server.Close()

			config := newTestPushConfig(&testGateway{})

			config.URL = server.URL
			config.Interval = 0
			config.Client = nil

			pusher, err := metrics.NewPusher(tt.Context(), metrics.NewRegistry(), config)
			assertErrorIs(tt, err, nil)

			err = pusher.Push(tt.Context())

			_, hasStatusErr := errors.AsType[metrics.PushStatusError](err)

			if hasStatusErr != test.isRejected || (err != nil) != test.isRejected {
				tt.Fatalf("status %d: err = %v, want rejected = %v", test.status, err, test.isRejected)
			}
		})
	}
}

func TestPusherRedirect(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		status         int
		expectedErr    error
		expectedMethod string
	}{
		{
			name:           "moved_permanently_turns_put_into_get",
			status:         http.StatusMovedPermanently,
			expectedErr:    metrics.ErrPushRedirected,
			expectedMethod: http.MethodGet,
		},
		{
			name:           "found_turns_put_into_get",
			status:         http.StatusFound,
			expectedErr:    metrics.ErrPushRedirected,
			expectedMethod: http.MethodGet,
		},
		{
			name:           "permanent_redirect_keeps_put",
			status:         http.StatusPermanentRedirect,
			expectedErr:    nil,
			expectedMethod: http.MethodPut,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			received := make(chan string, 1)

			receiver := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				received <- req.Method
			}))
			defer receiver.Close()

			proxy := httptest.NewServer(http.RedirectHandler(receiver.URL, test.status))
			defer proxy.Close()

			config := newTestPushConfig(&testGateway{})

			config.URL = proxy.URL
			config.Interval = 0
			config.Client = nil

			pusher, err := metrics.NewPusher(tt.Context(), metrics.NewRegistry(), config)
			assertErrorIs(tt, err, nil)
			assertErrorIs(tt, pusher.Push(tt.Context()), test.expectedErr)

			method := <-received
			if method != test.expectedMethod {
				tt.Fatalf("receiver got %s, want %s", method, test.expectedMethod)
			}
		})
	}
}

func TestPusherParallelShutdown(t *testing.T) {
	t.Parallel()

	const callerCount = 3

	tests := []struct {
		name          string
		status        int
		expectedErr   error
		expectedCount int64
	}{
		{name: "success_is_pushed_once", status: http.StatusOK, expectedErr: nil, expectedCount: 1},
		{
			name:          "failure_is_seen_by_every_caller",
			status:        http.StatusServiceUnavailable,
			expectedErr:   metrics.ErrPushRequest,
			expectedCount: callerCount,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			var requestCount atomic.Int64

			server := httptest.NewServer(http.HandlerFunc(func(resp http.ResponseWriter, _ *http.Request) {
				requestCount.Add(1)
				time.Sleep(20 * time.Millisecond)
				resp.WriteHeader(test.status)
			}))
			defer server.Close()

			config := newTestPushConfig(&testGateway{})

			config.URL = server.URL
			config.Client = nil

			pusher, err := metrics.NewPusher(tt.Context(), metrics.NewRegistry(), config)
			assertErrorIs(tt, err, nil)

			var wg sync.WaitGroup

			for range callerCount {
				wg.Go(func() {
					shutdownErr := pusher.OnShutdown(tt.Context())
					if errors.Is(shutdownErr, test.expectedErr) {
						return
					}

					tt.Errorf("err = %v, want %v", shutdownErr, test.expectedErr)
				})
			}

			wg.Wait()

			if requestCount.Load() != test.expectedCount {
				tt.Fatalf("requests = %d, want %d", requestCount.Load(), test.expectedCount)
			}
		})
	}
}

func TestPusherRejectsConflictingLabels(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		label string
	}{
		{name: "job_label", label: "job"},
		{name: "grouping_label", label: "instance"},
	}

	for _, test := range tests {
		t.Run(test.name, func(tt *testing.T) {
			tt.Parallel()

			gateway := &testGateway{status: http.StatusOK}
			config := newTestPushConfig(gateway)

			config.Interval = 0

			reg := metrics.NewRegistry()
			mustCounterSeries(tt, mustCounterVec(tt, reg, "taken_total", "", test.label), "x").Inc()

			pusher, err := metrics.NewPusher(tt.Context(), reg, config)
			assertErrorIs(tt, err, nil)
			assertErrorIs(tt, pusher.Push(tt.Context()), metrics.ErrPushLabelConflict)
			gateway.assertRequests(tt)
		})
	}
}

func createSeries(b *testing.B, seriesCount int) {
	b.Helper()

	vec, err := metrics.NewRegistry().NewCounterVec("items_total", "", "path", "code")
	if err != nil {
		b.Fatal(err)
	}

	for idx := range seriesCount {
		_, err = vec.With("/api/items/"+strconv.Itoa(idx), "200")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCounterVecCreateSeries(b *testing.B) {
	for _, seriesCount := range []int{100, 1_000, 10_000} {
		b.Run(strconv.Itoa(seriesCount), func(bb *testing.B) {
			bb.ReportAllocs()

			for bb.Loop() {
				createSeries(bb, seriesCount)
			}
		})
	}
}
