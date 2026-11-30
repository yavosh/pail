// Package secretapi serves Secrets Manager over AWS JSON 1.1.
package secretapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/yavosh/pail/internal/secret"
	"github.com/yavosh/pail/internal/sigv4"
)

const (
	service         = "secretsmanager"
	contentType     = "application/x-amz-json-1.1"
	maxRequestBytes = 1 << 20
)

// TargetPrefix identifies Secrets Manager operations in X-Amz-Target.
const TargetPrefix = service + "."

// Secrets is the store used by the HTTP handler.
type Secrets interface {
	Create(context.Context, secret.CreateInput) (secret.VersionResult, error)
	Describe(context.Context, string) (secret.Metadata, error)
	Get(context.Context, secret.GetInput) (secret.ValueResult, error)
	Put(context.Context, secret.PutInput) (secret.VersionResult, error)
}

// Options configures authentication and secret storage.
type Options struct {
	AccessKeyID, SecretAccessKey string
	Secrets                      Secrets
}

type opFunc func(context.Context, []byte) (any, error)

type handler struct {
	verifier *sigv4.Verifier
	secrets  Secrets
	ops      map[string]opFunc
}

// New returns a Secrets Manager handler.
func New(opts Options) http.Handler {
	h := &handler{
		verifier: sigv4.New(opts.AccessKeyID, opts.SecretAccessKey),
		secrets:  opts.Secrets,
	}
	h.ops = map[string]opFunc{
		"CreateSecret":   operation(h.createSecret),
		"DescribeSecret": operation(h.describeSecret),
		"GetSecretValue": operation(h.getSecretValue),
		"PutSecretValue": operation(h.putSecretValue),
	}
	return h
}

func operation[In, Out any](fn func(context.Context, In) (Out, error)) opFunc {
	return func(ctx context.Context, data []byte) (any, error) {
		data = bytes.TrimSpace(data)
		var in In
		if len(data) == 0 || data[0] != '{' || json.Unmarshal(data, &in) != nil {
			return nil, &secret.Error{Code: "SerializationException", Message: "invalid json request"}
		}
		return fn(ctx, in)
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
	clogSecretapi().Info("request", "op", op, "status", status, "duration", time.Since(start))
}

func (h *handler) serve(w http.ResponseWriter, r *http.Request, fn opFunc) int {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	if err := h.verifier.VerifyService(r, service); err != nil {
		return writeAuthError(w, err)
	}
	if r.Method != http.MethodPost || r.URL.Path != "/" || fn == nil {
		return writeError(w, http.StatusBadRequest, "UnknownOperationException", "unknown operation")
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return writeAuthError(w, err)
	}
	result, err := fn(r.Context(), body)
	if err != nil {
		if api, ok := errors.AsType[*secret.Error](err); ok {
			return writeError(w, http.StatusBadRequest, api.Code, api.Message)
		}
		return writeError(w, http.StatusInternalServerError, "InternalServiceError", "internal failure")
	}
	data, err := json.Marshal(result)
	if err != nil {
		return writeError(w, http.StatusInternalServerError, "InternalServiceError", "encode response")
	}
	if _, ok := result.(getResponse); ok {
		w.Header().Set("Cache-Control", "no-store")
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
