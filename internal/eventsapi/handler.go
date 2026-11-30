// Package eventsapi serves EventBridge over AWS JSON 1.1.
package eventsapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/yavosh/pail/internal/eventbridge"
	"github.com/yavosh/pail/internal/sigv4"
)

const (
	service         = "events"
	contentType     = "application/x-amz-json-1.1"
	maxRequestBytes = 8 << 20
)

// TargetPrefix identifies EventBridge operations in X-Amz-Target.
const TargetPrefix = "AWSEvents."

// Events is the engine used by the EventBridge handler.
type Events interface {
	CreateBus(context.Context, string, string) (eventbridge.Bus, error)
	DescribeBus(context.Context, string) (eventbridge.Bus, error)
	DeleteBus(context.Context, string) error
	PutRule(context.Context, eventbridge.RuleInput) (eventbridge.Rule, error)
	DescribeRule(context.Context, string, string) (eventbridge.Rule, error)
	SetRuleEnabled(context.Context, string, string, bool) error
	DeleteRule(context.Context, string, string) error
	PutTargets(context.Context, string, string, []eventbridge.Target) ([]eventbridge.TargetResult, error)
	ListTargets(context.Context, string, string, int, string) ([]eventbridge.Target, string, error)
	RemoveTargets(context.Context, string, string, []string) ([]eventbridge.TargetResult, error)
	PutEvents(context.Context, []eventbridge.EventInput, string) ([]eventbridge.EventResult, error)
}

// Options configures EventBridge authentication and storage.
type Options struct {
	AccessKeyID, SecretAccessKey string
	Events                       Events
}

type opFunc func(*http.Request) (any, error)

type handler struct {
	verifier *sigv4.Verifier
	events   Events
	ops      map[string]opFunc
}

// New returns an EventBridge handler.
func New(opts Options) http.Handler {
	h := &handler{verifier: sigv4.New(opts.AccessKeyID, opts.SecretAccessKey), events: opts.Events}
	h.ops = map[string]opFunc{
		"CreateEventBus":    operation(h.createBus),
		"DescribeEventBus":  operation(h.describeBus),
		"DeleteEventBus":    operation(h.deleteBus),
		"PutRule":           operation(h.putRule),
		"DescribeRule":      operation(h.describeRule),
		"EnableRule":        operation(h.setRule(true)),
		"DisableRule":       operation(h.setRule(false)),
		"DeleteRule":        operation(h.deleteRule),
		"PutTargets":        operation(h.putTargets),
		"ListTargetsByRule": operation(h.listTargets),
		"RemoveTargets":     operation(h.removeTargets),
		"PutEvents":         operation(h.putEvents),
		"TestEventPattern":  operation(testEventPattern),
	}
	return h
}

func operation[In, Out any](fn func(*http.Request, In) (Out, error)) opFunc {
	return func(r *http.Request) (any, error) {
		var in *In
		if json.UnmarshalRead(r.Body, &in) != nil || in == nil {
			return nil, &eventbridge.Error{Code: "SerializationException", Message: "invalid json request"}
		}
		return fn(r, *in)
	}
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var requestID [16]byte
	_, _ = rand.Read(requestID[:])
	w.Header().Set("X-Amzn-RequestId", hex.EncodeToString(requestID[:]))
	w.Header().Set("Content-Type", contentType)
	op, ok := strings.CutPrefix(r.Header.Get("X-Amz-Target"), TargetPrefix)
	fn := h.ops[op]
	if !ok || fn == nil {
		op, fn = "unknown", nil
	}
	status := h.serve(w, r, fn)
	clogEventsapi().Info("request", "op", op, "status", status, "duration", time.Since(start))
}

func (h *handler) serve(w http.ResponseWriter, r *http.Request, fn opFunc) int {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	if err := h.verifier.VerifyService(r, service); err != nil {
		return writeAuthError(w, err)
	}
	if r.Method != http.MethodPost || r.URL.Path != "/" || fn == nil {
		return writeError(w, http.StatusBadRequest, "UnknownOperationException", "unknown operation")
	}
	if h.events == nil {
		return writeError(w, http.StatusInternalServerError, "InternalException", "eventbridge is unavailable")
	}
	result, err := fn(r)
	if err != nil {
		if api, ok := errors.AsType[*eventbridge.Error](err); ok {
			return writeError(w, http.StatusBadRequest, api.Code, api.Message)
		}
		clogEventsapi().Error("operation failed", "error", err)
		return writeError(w, http.StatusInternalServerError, "InternalException", "internal failure")
	}
	if _, ok := result.(empty); ok {
		w.WriteHeader(http.StatusOK)
		return http.StatusOK
	}
	data, err := json.Marshal(result)
	if err != nil {
		return writeError(w, http.StatusInternalServerError, "InternalException", "encode response")
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
	return http.StatusOK
}

func writeAuthError(w http.ResponseWriter, err error) int {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return writeError(w, http.StatusRequestEntityTooLarge, "RequestEntityTooLargeException", "request body exceeds the limit")
	}
	code := "InvalidSignatureException"
	switch {
	case errors.Is(err, sigv4.ErrMissingAuth):
		code = "MissingAuthenticationTokenException"
	case errors.Is(err, sigv4.ErrInvalidAccessKeyID):
		code = "UnrecognizedClientException"
	case errors.Is(err, sigv4.ErrMalformedAuth), errors.Is(err, sigv4.ErrUnsupportedAuth):
		code = "IncompleteSignatureException"
	case errors.Is(err, sigv4.ErrNotImplemented):
		code = "UnsupportedOperationException"
	}
	return writeError(w, http.StatusBadRequest, code, "request authentication failed")
}

func writeError(w http.ResponseWriter, status int, code, message string) int {
	data, _ := json.Marshal(struct {
		Type    string `json:"__type"`
		Message string `json:"message"`
	}{code, message})
	w.Header().Set("X-Amzn-Errortype", code)
	w.WriteHeader(status)
	_, _ = w.Write(data)
	return status
}
