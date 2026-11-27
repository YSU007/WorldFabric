package telemetry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"time"
)

const (
	internalSpan = 1
	serverSpan   = 2
	clientSpan   = 3

	sampledFlag     = 1
	hasRemoteParent = 1 << 8
	parentIsRemote  = 1 << 9
	spanStatusError = 2
)

type spanKey struct{}

type activeTrace struct {
	span      spanContext
	telemetry *Telemetry
}

func traceFromContext(ctx context.Context) activeTrace {
	trace, _ := ctx.Value(spanKey{}).(activeTrace)
	return trace
}

type spanContext struct {
	trace  [16]byte
	span   [8]byte
	flags  byte
	remote bool
}

func (s spanContext) valid() bool {
	return s.trace != [16]byte{} && s.span != [8]byte{}
}

func (s spanContext) sampled() bool {
	return s.valid() && s.flags&sampledFlag != 0
}

func (s spanContext) traceparent() string {
	var out [55]byte
	copy(out[:], "00-")
	hex.Encode(out[3:35], s.trace[:])
	out[35] = '-'
	hex.Encode(out[36:52], s.span[:])
	out[52] = '-'
	hex.Encode(out[53:], []byte{s.flags})
	return string(out[:])
}

func parseTraceparent(value string) spanContext {
	if len(value) < 55 || value[2] != '-' || value[35] != '-' || value[52] != '-' {
		return spanContext{}
	}
	if !lowerHex(value[:2]) || value[:2] == "ff" ||
		!lowerHex(value[3:35]) || !lowerHex(value[36:52]) || !lowerHex(value[53:55]) {
		return spanContext{}
	}
	if len(value) > 55 && (value[:2] == "00" || value[55] != '-' || len(value) == 56) {
		return spanContext{}
	}
	var parent spanContext
	hex.Decode(parent.trace[:], []byte(value[3:35]))
	hex.Decode(parent.span[:], []byte(value[36:52]))
	if !parent.valid() {
		return spanContext{}
	}
	var flags [1]byte
	hex.Decode(flags[:], []byte(value[53:55]))
	parent.flags = flags[0] & sampledFlag
	parent.remote = true
	return parent
}

func lowerHex(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func newSpanContext(parent spanContext) spanContext {
	current := spanContext{trace: parent.trace, flags: parent.flags}
	if !parent.valid() {
		if _, err := rand.Read(current.trace[:]); err != nil {
			return spanContext{}
		}
		current.flags = sampledFlag
	}
	if _, err := rand.Read(current.span[:]); err != nil {
		return spanContext{}
	}
	return current
}

type traceSpan struct {
	TraceID      string      `json:"traceId"`
	SpanID       string      `json:"spanId"`
	ParentSpanID string      `json:"parentSpanId,omitempty"`
	Flags        uint32      `json:"flags"`
	Kind         uint8       `json:"kind"`
	Name         string      `json:"name"`
	StartTime    int64       `json:"startTimeUnixNano,string"`
	EndTime      int64       `json:"endTimeUnixNano,string"`
	Attributes   []attribute `json:"attributes"`
	Status       *spanStatus `json:"status,omitempty"`
}

type spanStatus struct {
	Code uint8 `json:"code"`
}

type attribute struct {
	Key   string    `json:"key"`
	Value attrValue `json:"value"`
}

type attrValue struct {
	String string `json:"stringValue,omitempty"`
	Int    int    `json:"intValue,string,omitempty"`
}

func stringAttribute(key, value string) attribute {
	return attribute{Key: key, Value: attrValue{String: value}}
}

func newTraceSpan(current, parent spanContext, kind uint8, name string, start, end time.Time) traceSpan {
	result := traceSpan{
		TraceID: hex.EncodeToString(current.trace[:]), SpanID: hex.EncodeToString(current.span[:]),
		Flags: uint32(current.flags), Kind: kind, Name: name,
		StartTime: start.UnixNano(), EndTime: start.Add(end.Sub(start)).UnixNano(),
	}
	if parent.valid() {
		result.ParentSpanID = hex.EncodeToString(parent.span[:])
		result.Flags |= hasRemoteParent
		if parent.remote {
			result.Flags |= parentIsRemote
		}
	}
	return result
}

func httpSpan(current, parent spanContext, kind uint8, method, route string, status int, start, end time.Time) traceSpan {
	result := newTraceSpan(current, parent, kind, method, start, end)
	result.Attributes = make([]attribute, 0, 3)
	result.Attributes = append(result.Attributes, stringAttribute("http.request.method", method))
	if route != "" && route != "unknown" {
		result.Name += " " + route
		result.Attributes = append(result.Attributes, stringAttribute("http.route", route))
	}
	if status != 0 {
		result.Attributes = append(result.Attributes, attribute{
			Key: "http.response.status_code", Value: attrValue{Int: status},
		})
	}
	if status >= http.StatusInternalServerError || kind == clientSpan && (status == 0 || status >= http.StatusBadRequest) {
		result.Status = &spanStatus{Code: spanStatusError}
	}
	return result
}
