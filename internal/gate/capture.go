package gate

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

type captureWriter struct {
	writer   http.ResponseWriter
	capture  bool
	limit    int
	status   int
	wrote    bool
	overflow bool
	body     bytes.Buffer
}

func newCaptureWriter(w http.ResponseWriter, capture bool, limit int) *captureWriter {
	return &captureWriter{writer: w, capture: capture, limit: limit, status: http.StatusOK}
}

func (w *captureWriter) Header() http.Header {
	return w.writer.Header()
}

func (w *captureWriter) WriteHeader(status int) {
	if w.wrote {
		return
	}
	w.status = status
	w.wrote = true
	w.writer.WriteHeader(status)
}

func (w *captureWriter) Write(p []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	if w.capture && !w.overflow {
		if w.body.Len()+len(p) > w.limit {
			w.overflow = true
			w.body.Reset()
		} else {
			_, _ = w.body.Write(p)
		}
	}
	return w.writer.Write(p)
}

func (w *captureWriter) Unwrap() http.ResponseWriter {
	return w.writer
}

func (w *captureWriter) Status() int {
	return w.status
}

func (w *captureWriter) Fail() {
	if !w.wrote {
		w.WriteHeader(http.StatusInternalServerError)
	}
}

func (w *captureWriter) BodyBytes() []byte {
	return append([]byte(nil), w.body.Bytes()...)
}

type bodyTee struct {
	reader   io.ReadCloser
	limit    int
	overflow bool
	buf      bytes.Buffer
}

func newBodyTee(r io.ReadCloser, limit int) *bodyTee {
	return &bodyTee{reader: r, limit: limit}
}

func (b *bodyTee) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	if n > 0 && !b.overflow {
		if b.buf.Len()+n > b.limit {
			b.overflow = true
			b.buf.Reset()
		} else {
			_, _ = b.buf.Write(p[:n])
		}
	}
	return n, err
}

func (b *bodyTee) Close() error {
	return b.reader.Close()
}

func (b *bodyTee) BodyBytes() []byte {
	return append([]byte(nil), b.buf.Bytes()...)
}

func isBusinessError(status int, header http.Header) bool {
	if status >= http.StatusInternalServerError {
		return true
	}
	flag := strings.ToLower(strings.TrimSpace(header.Get("X-Business-Error")))
	return flag == "true" || flag == "1"
}

func equivalentResponse(a, b []byte) bool {
	ca, okA := canonicalJSON(a)
	cb, okB := canonicalJSON(b)
	if okA && okB {
		return bytes.Equal(ca, cb)
	}
	return bytes.Equal(bytes.TrimSpace(a), bytes.TrimSpace(b))
}

func canonicalJSON(body []byte) ([]byte, bool) {
	if len(body) == 0 {
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, false
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, false
	}
	out, err := json.Marshal(value)
	if err != nil {
		return nil, false
	}
	return out, true
}
