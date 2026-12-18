package metrics

import (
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
	bucketLabelName     = "le"

	floatBitSize         = 64
	initialExpositionCap = 1 << 12
	maxPooledBufCap      = 1 << 20
)

func (r *Registry) WritePrometheus(dst io.Writer) (err error) {
	families := r.snapshotFamilies()
	if len(families) == 0 {
		return nil
	}

	bufPtr := r.acquireBuffer()
	defer r.releaseBuffer(bufPtr)

	buf := (*bufPtr)[:0]
	for _, family := range families {
		buf = family.appendPrometheus(buf)
	}

	*bufPtr = buf

	if len(buf) == 0 {
		return nil
	}

	_, err = dst.Write(buf)

	return err
}

func (r *Registry) Handler() (handler http.Handler) {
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
			return
		}
	})
}

func (r *Registry) acquireBuffer() (bufPtr *[]byte) {
	pooled := r.bufPool.Get()
	if pooled == nil {
		buf := make([]byte, 0, initialExpositionCap)

		return &buf
	}

	var ok bool

	bufPtr, ok = pooled.(*[]byte)
	if ok && bufPtr != nil {
		return bufPtr
	}

	buf := make([]byte, 0, initialExpositionCap)

	return &buf
}

func (r *Registry) releaseBuffer(bufPtr *[]byte) {
	if cap(*bufPtr) > maxPooledBufCap {
		return
	}

	*bufPtr = (*bufPtr)[:0]
	r.bufPool.Put(bufPtr)
}

func appendHeader(src []byte, name, help, metricType string) (buf []byte) {
	buf = src

	if help != "" {
		buf = append(buf, "# HELP "...)
		buf = append(buf, name...)
		buf = append(buf, ' ')
		buf = appendEscapedHelp(buf, help)
		buf = append(buf, '\n')
	}

	buf = append(buf, "# TYPE "...)
	buf = append(buf, name...)
	buf = append(buf, ' ')
	buf = append(buf, metricType...)
	buf = append(buf, '\n')

	return buf
}

func appendOptionalLabels(src []byte, labelNames, labelValues []string) (buf []byte) {
	if len(labelNames) == 0 || len(labelValues) == 0 {
		return src
	}

	return appendLabels(src, labelNames, labelValues)
}

func appendLabels(src []byte, labelNames, labelValues []string) (buf []byte) {
	buf = append(src, '{')
	buf = appendLabelPairs(buf, labelNames, labelValues)
	buf = append(buf, '}')

	return buf
}

func appendBucketLabels(src []byte, labelNames, labelValues []string, bound float64) (buf []byte) {
	buf = append(src, '{')

	if len(labelNames) > 0 && len(labelValues) > 0 {
		buf = appendLabelPairs(buf, labelNames, labelValues)
		buf = append(buf, ',')
	}

	buf = append(buf, bucketLabelName...)
	buf = append(buf, `="`...)
	buf = strconv.AppendFloat(buf, bound, 'g', -1, floatBitSize)
	buf = append(buf, `"}`...)

	return buf
}

func appendInfBucketLabels(src []byte, labelNames, labelValues []string) (buf []byte) {
	buf = append(src, '{')

	if len(labelNames) > 0 && len(labelValues) > 0 {
		buf = appendLabelPairs(buf, labelNames, labelValues)
		buf = append(buf, ',')
	}

	buf = append(buf, bucketLabelName...)
	buf = append(buf, `="+Inf"}`...)

	return buf
}

func appendLabelPairs(src []byte, labelNames, labelValues []string) (buf []byte) {
	if len(labelNames) == 0 || len(labelValues) == 0 {
		return src
	}

	buf = src

	pairCount := min(len(labelNames), len(labelValues))

	for idx := range pairCount {
		if idx > 0 {
			buf = append(buf, ',')
		}

		buf = append(buf, labelNames[idx]...)
		buf = append(buf, `="`...)
		buf = appendEscapedLabelValue(buf, labelValues[idx])
		buf = append(buf, '"')
	}

	return buf
}

func appendEscapedHelp(src []byte, text string) (buf []byte) {
	buf = src

	start := 0

	for idx := range len(text) {
		switch text[idx] {
		case '\\':
			buf = append(buf, text[start:idx]...)
			buf = append(buf, '\\', '\\')
			start = idx + 1

		case '\n':
			buf = append(buf, text[start:idx]...)
			buf = append(buf, '\\', 'n')
			start = idx + 1
		}
	}

	return append(buf, text[start:]...)
}

func appendEscapedLabelValue(src []byte, text string) (buf []byte) {
	buf = src

	start := 0

	for idx := range len(text) {
		switch text[idx] {
		case '\\':
			buf = append(buf, text[start:idx]...)
			buf = append(buf, '\\', '\\')
			start = idx + 1

		case '"':
			buf = append(buf, text[start:idx]...)
			buf = append(buf, '\\', '"')
			start = idx + 1

		case '\n':
			buf = append(buf, text[start:idx]...)
			buf = append(buf, '\\', 'n')
			start = idx + 1
		}
	}

	return append(buf, text[start:]...)
}
