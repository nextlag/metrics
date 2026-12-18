package metrics

import (
	"context"
	"io"
	"net/http"
	"strconv"
)

const (
	prometheusContentType = "text/plain; version=0.0.4; charset=utf-8"
	allowedMethodsHeader  = http.MethodGet + ", " + http.MethodHead

	metricTypeCounter   = "counter"
	metricTypeGauge     = "gauge"
	metricTypeHistogram = "histogram"

	bucketLabelName = "le"
	bucketSuffix    = "_bucket"
	sumSuffix       = "_sum"
	countSuffix     = "_count"

	decimalBase         = 10
	floatBitSize        = 64
	exportReserveFactor = 8
)

func (r *Registry) WritePrometheus(dst io.Writer) (err error) {
	buf := r.exportFamilies(r.loadFamilies())
	if len(buf) == 0 {
		return nil
	}

	_, err = dst.Write(buf)

	return err
}

func (r *Registry) exportFamilies(families []registeredFamily) (buf []byte) {
	lastSize := r.lastExportSize.Load()

	buf = make([]byte, 0, lastSize+lastSize/exportReserveFactor)

	for _, family := range families {
		buf = family.appendFamily(buf)
	}

	r.lastExportSize.Store(int64(len(buf)))

	return buf
}

func (r *Registry) Handler() (handler http.Handler) {
	return r.HandlerWithErrors(func(context.Context, error) {})
}

func (r *Registry) HandlerWithErrors(report func(ctx context.Context, err error)) (handler http.Handler) {
	return http.HandlerFunc(func(resp http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			resp.Header().Set("Allow", allowedMethodsHeader)
			http.Error(resp, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)

			return
		}

		resp.Header().Set("Content-Type", prometheusContentType)

		if req.Method == http.MethodHead {
			resp.WriteHeader(http.StatusOK)

			return
		}

		err := r.WritePrometheus(resp)
		if err != nil {
			report(req.Context(), err)
		}
	})
}

func appendHeader(dst []byte, spec familySpec) (buf []byte) {
	buf = dst

	if spec.help != "" {
		buf = append(buf, "# HELP "...)
		buf = append(buf, spec.name...)
		buf = append(buf, ' ')
		buf = appendEscaped(buf, spec.help, false)
		buf = append(buf, '\n')
	}

	buf = append(buf, "# TYPE "...)
	buf = append(buf, spec.name...)
	buf = append(buf, ' ')
	buf = append(buf, spec.metricType...)
	buf = append(buf, '\n')

	return buf
}

func appendSampleName(dst []byte, name, suffix string, labelNames, labelValues []string) (buf []byte) {
	buf = append(dst, name...)
	buf = append(buf, suffix...)

	if len(labelNames) > 0 {
		buf = append(buf, '{')
		buf = appendLabelPairs(buf, labelNames, labelValues)
		buf = append(buf, '}')
	}

	buf = append(buf, ' ')

	return buf
}

func appendBucketName(dst []byte, name string, labelNames, labelValues []string, bound float64) (buf []byte) {
	buf = append(dst, name...)
	buf = append(buf, bucketSuffix...)
	buf = append(buf, '{')

	if len(labelNames) > 0 {
		buf = appendLabelPairs(buf, labelNames, labelValues)
		buf = append(buf, ',')
	}

	buf = append(buf, bucketLabelName...)
	buf = append(buf, `="`...)
	buf = strconv.AppendFloat(buf, bound, 'g', -1, floatBitSize)
	buf = append(buf, `"} `...)

	return buf
}

func appendLabelPairs(dst []byte, labelNames, labelValues []string) (buf []byte) {
	buf = dst

	for idx, name := range labelNames {
		if idx > 0 {
			buf = append(buf, ',')
		}

		buf = append(buf, name...)
		buf = append(buf, `="`...)
		buf = appendEscaped(buf, labelValues[idx], true)
		buf = append(buf, '"')
	}

	return buf
}

func appendEscaped(dst []byte, text string, isQuoted bool) (buf []byte) {
	buf = dst

	start := 0

	for idx := range len(text) {
		ch := text[idx]
		isSpecial := ch == '\\' || ch == '\n' || (ch == '"' && isQuoted)

		if isSpecial {
			buf = append(buf, text[start:idx]...)
			buf = append(buf, '\\', resolveEscapeCode(ch))
			start = idx + 1
		}
	}

	buf = append(buf, text[start:]...)

	return buf
}

func resolveEscapeCode(ch byte) (code byte) {
	if ch == '\n' {
		return 'n'
	}

	return ch
}
