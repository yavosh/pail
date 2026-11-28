// Package stsapi serves caller identity over the AWS Query protocol.
package stsapi

import (
	"crypto/rand"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/yavosh/pail/internal/account"
	"github.com/yavosh/pail/internal/sigv4"
)

const (
	version        = "2011-06-15"
	xmlns          = "https://sts.amazonaws.com/doc/" + version + "/"
	maxRequestSize = 4 << 10
)

// Handler verifies requests for the configured local account.
type Handler struct {
	verifier *sigv4.Verifier
}

// New returns an STS handler for the given static credentials.
func New(accessKeyID, secretAccessKey string) *Handler {
	return &Handler{verifier: sigv4.New(accessKeyID, secretAccessKey)}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	requestID := newRequestID()
	w.Header().Set("x-amzn-RequestId", requestID)
	w.Header().Set("Content-Type", "text/xml")
	status := h.serve(w, r, requestID)
	clogStsapi().Info("request", "method", r.Method, "status", status, "duration", time.Since(start))
}

func (h *Handler) serve(w http.ResponseWriter, r *http.Request, requestID string) int {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestSize)
	if err := h.verifier.VerifyService(r, "sts"); err != nil {
		return writeAuthError(w, requestID, err)
	}
	if r.URL.EscapedPath() != "/" {
		return writeError(w, requestID, http.StatusNotFound, "NotFound", "the path is not supported")
	}
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		return writeError(w, requestID, http.StatusBadRequest, "InvalidAction", "use GET or POST")
	}
	if err := r.ParseForm(); err != nil {
		return writeError(w, requestID, http.StatusBadRequest, "InvalidQueryParameter", "invalid query parameters")
	}
	if r.Header.Get("X-Amz-Security-Token") != "" || r.Form.Has("X-Amz-Security-Token") {
		return writeError(w, requestID, http.StatusForbidden, "InvalidClientTokenId", "session credentials are not supported")
	}
	if r.Form.Get("Action") == "" {
		return writeError(w, requestID, http.StatusBadRequest, "MissingAction", "action is required")
	}
	if len(r.Form["Action"]) != 1 || r.Form.Get("Action") != "GetCallerIdentity" {
		return writeError(w, requestID, http.StatusBadRequest, "InvalidAction", "action is not supported")
	}
	if r.Form.Get("Version") == "" {
		return writeError(w, requestID, http.StatusBadRequest, "MissingParameter", "version is required")
	}
	if len(r.Form["Version"]) != 1 || r.Form.Get("Version") != version {
		return writeError(w, requestID, http.StatusBadRequest, "InvalidParameterValue", "version is not supported")
	}

	type identity struct {
		ARN     string `xml:"Arn"`
		UserID  string `xml:"UserId"`
		Account string
	}
	type metadata struct {
		RequestID string `xml:"RequestId"`
	}
	_ = xml.NewEncoder(w).Encode(struct {
		XMLName          xml.Name `xml:"GetCallerIdentityResponse"`
		XMLNS            string   `xml:"xmlns,attr"`
		Result           identity `xml:"GetCallerIdentityResult"`
		ResponseMetadata metadata
	}{XMLNS: xmlns,
		Result:           identity{ARN: "arn:aws:iam::" + account.ID + ":root", UserID: account.ID, Account: account.ID},
		ResponseMetadata: metadata{RequestID: requestID},
	})
	return http.StatusOK
}

func writeAuthError(w http.ResponseWriter, requestID string, err error) int {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return writeError(w, requestID, http.StatusRequestEntityTooLarge, "RequestEntityTooLarge", "request body exceeds the limit")
	}
	switch {
	case errors.Is(err, sigv4.ErrMissingAuth), errors.Is(err, sigv4.ErrNotImplemented):
		return writeError(w, requestID, http.StatusForbidden, "MissingAuthenticationToken", "an authorization header is required")
	case errors.Is(err, sigv4.ErrInvalidAccessKeyID):
		return writeError(w, requestID, http.StatusForbidden, "InvalidClientTokenId", "invalid access key id")
	case errors.Is(err, sigv4.ErrSignatureMismatch), errors.Is(err, sigv4.ErrUnsignedHeader):
		return writeError(w, requestID, http.StatusForbidden, "SignatureDoesNotMatch", "the signature does not match")
	case errors.Is(err, sigv4.ErrRequestTimeTooSkewed):
		return writeError(w, requestID, http.StatusBadRequest, "RequestExpired", "the request has expired")
	case errors.Is(err, sigv4.ErrMalformedAuth), errors.Is(err, sigv4.ErrUnsupportedAuth):
		return writeError(w, requestID, http.StatusBadRequest, "IncompleteSignature", "the signature is malformed")
	default:
		return writeError(w, requestID, http.StatusBadRequest, "InvalidQueryParameter", "could not read the request")
	}
}

func writeError(w http.ResponseWriter, requestID string, status int, code, message string) int {
	type fault struct{ Type, Code, Message string }
	w.WriteHeader(status)
	_ = xml.NewEncoder(w).Encode(struct {
		XMLName   xml.Name `xml:"ErrorResponse"`
		XMLNS     string   `xml:"xmlns,attr"`
		Error     fault
		RequestID string `xml:"RequestId"`
	}{XMLNS: xmlns, Error: fault{Type: "Sender", Code: code, Message: message}, RequestID: requestID})
	return status
}

func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
