// Package console serves pail's local service browser.
package console

import (
	"bytes"
	"context"
	"embed"
	json "encoding/json/v2"
	"errors"
	"io"
	"mime"
	"net/http"
	"path"
	"strconv"
	"time"

	"github.com/yavosh/pail/internal/cognito"
	"github.com/yavosh/pail/internal/eventbridge"
	"github.com/yavosh/pail/internal/kms"
	"github.com/yavosh/pail/internal/queue"
	"github.com/yavosh/pail/internal/secret"
	"github.com/yavosh/pail/internal/sigv4"
	"github.com/yavosh/pail/internal/store"
	"github.com/yavosh/pail/internal/topic"
	"github.com/yavosh/pail/internal/vfs"
)

const (
	// Path is the console's reserved endpoint prefix.
	Path           = "/_pail/console/"
	signingService = "pail-console"
)

//go:embed assets/*
var assets embed.FS

// Objects provides the S3 read paths used by the console.
type Objects interface {
	ListBuckets(context.Context) ([]store.BucketInfo, error)
	ListObjects(context.Context, string, string, string) ([]store.ObjectInfo, error)
	HeadObjectVersion(context.Context, string, string, string) (store.ObjectInfo, error)
	GetObjectVersion(context.Context, string, string, string) (vfs.File, store.ObjectInfo, error)
}

// Queues provides queue definitions and statistics.
type Queues interface {
	ListQueues(context.Context, string, int, string) ([]string, string, error)
	Attributes(context.Context, string, []string) (map[string]string, error)
}

// Topics provides topics and their subscriptions.
type Topics interface {
	ListTopics(context.Context, string) ([]string, string, error)
	TopicAttributes(context.Context, string) ([]topic.Attribute, error)
	ListSubscriptionsByTopic(context.Context, string, string) ([]topic.Subscription, string, error)
	SubscriptionAttributes(context.Context, string) ([]topic.Attribute, error)
}

// Keys provides public key metadata.
type Keys interface {
	ListKeys(context.Context, int, string) ([]kms.KeyEntry, string, error)
	Describe(context.Context, string) (kms.Metadata, error)
}

// Events provides EventBridge configuration.
type Events interface {
	ListBuses(context.Context) ([]eventbridge.Bus, error)
	ListRules(context.Context, string) ([]eventbridge.Rule, error)
	DescribeRule(context.Context, string, string) (eventbridge.Rule, error)
	ListTargets(context.Context, string, string, int, string) ([]eventbridge.Target, string, error)
}

// Secrets provides metadata without exposing secret values.
type Secrets interface {
	ListNames(context.Context) ([]string, error)
	Describe(context.Context, string) (secret.Metadata, error)
}

// Options configures the local console.
type Options struct {
	AccessKeyID, SecretAccessKey, Region string
	Objects                              Objects
	Queues                               Queues
	Topics                               Topics
	Keys                                 Keys
	Events                               Events
	Secrets                              Secrets
	Cognito                              *cognito.Engine
}

type handler struct {
	opts Options
	auth *sigv4.Verifier
}

type location struct {
	Service string `json:"service,omitempty"`
	View    string `json:"view,omitempty"`
	Name    string `json:"name,omitempty"`
	Parent  string `json:"parent,omitempty"`
	Prefix  string `json:"prefix,omitempty"`
	Cursor  string `json:"cursor,omitempty"`
}

type page struct {
	Title   string   `json:"title"`
	Columns []string `json:"columns,omitempty"`
	Rows    []row    `json:"rows,omitempty"`
	Facts   []fact   `json:"facts,omitempty"`
	Next    string   `json:"next,omitempty"`
	Empty   string   `json:"empty,omitempty"`
}

type row struct {
	Cells []string  `json:"cells"`
	To    *location `json:"to,omitempty"`
}

type fact struct {
	Label string `json:"label"`
	Value string `json:"value"`
}

// New returns the console's static assets and signed read endpoints.
func New(opts Options) http.Handler {
	h := &handler{opts: opts, auth: sigv4.New(opts.AccessKeyID, opts.SecretAccessKey)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, Path, http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("GET "+Path+"{$}", asset("index.html", "text/html; charset=utf-8"))
	mux.HandleFunc("GET "+Path+"app.js", asset("app.js", "text/javascript; charset=utf-8"))
	mux.HandleFunc("GET "+Path+"app.css", asset("app.css", "text/css; charset=utf-8"))
	mux.HandleFunc("GET "+Path+"licenses.txt", asset("licenses.txt", "text/plain; charset=utf-8"))
	mux.HandleFunc("GET "+Path+"config", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, struct {
			Region string `json:"region"`
		}{opts.Region})
	})
	mux.HandleFunc("POST "+Path+"browse", h.browse)
	mux.HandleFunc("POST "+Path+"download", h.download)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'none'; base-uri 'none'; frame-ancestors 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

func asset(name, contentType string) http.HandlerFunc {
	data, err := assets.ReadFile("assets/" + name)
	return func(w http.ResponseWriter, r *http.Request) {
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", contentType)
		http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(data))
	}
}

func (h *handler) readLocation(w http.ResponseWriter, r *http.Request) (location, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	if err := h.auth.VerifyService(r, signingService); err != nil {
		switch {
		case errors.Is(err, sigv4.ErrRequestTimeTooSkewed):
			writeError(w, http.StatusBadRequest, "Check the clock on this device and try again.")
		default:
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				writeError(w, http.StatusRequestEntityTooLarge, "This request is too large.")
				return location{}, false
			}
			writeError(w, http.StatusUnauthorized, "pail rejected these credentials.")
		}
		return location{}, false
	}
	var loc *location
	if err := json.UnmarshalRead(r.Body, &loc); err != nil || loc == nil {
		writeError(w, http.StatusBadRequest, "This request is invalid.")
		return location{}, false
	}
	return *loc, true
}

func (h *handler) browse(w http.ResponseWriter, r *http.Request) {
	loc, ok := h.readLocation(w, r)
	if !ok {
		return
	}
	result, err := h.load(r.Context(), loc)
	if err != nil {
		writeResourceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *handler) download(w http.ResponseWriter, r *http.Request) {
	loc, ok := h.readLocation(w, r)
	if !ok {
		return
	}
	if loc.Parent == "" || loc.Name == "" {
		writeError(w, http.StatusBadRequest, "Choose an object to download.")
		return
	}
	f, object, err := h.opts.Objects.GetObjectVersion(r.Context(), loc.Parent, loc.Name, "")
	if err != nil {
		writeResourceError(w, err)
		return
	}
	defer func() { _ = f.Close() }()
	filename := path.Base(object.Key)
	if filename == "." || filename == "/" {
		filename = "object"
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": filename}))
	w.Header().Set("Content-Length", strconv.FormatInt(object.Size, 10))
	_, _ = io.Copy(w, f)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, struct {
		Error string `json:"error"`
	}{message})
}

var errLocation = errors.New("invalid console location")

func writeResourceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errLocation), errors.Is(err, store.ErrInvalidName):
		writeError(w, http.StatusBadRequest, "This resource address is invalid.")
	case errors.Is(err, store.ErrNoSuchBucket), errors.Is(err, store.ErrNoSuchKey),
		errors.Is(err, queue.ErrQueueDoesNotExist), errors.Is(err, topic.ErrNotFound), notFound(err):
		writeError(w, http.StatusNotFound, "This resource is no longer available.")
	default:
		writeError(w, http.StatusInternalServerError, "pail could not load this resource.")
	}
}

func notFound(err error) bool {
	if e, ok := errors.AsType[*eventbridge.Error](err); ok {
		return e.Code == "ResourceNotFoundException"
	}
	if e, ok := errors.AsType[*secret.Error](err); ok {
		return e.Code == "ResourceNotFoundException"
	}
	if e, ok := errors.AsType[*kms.Error](err); ok {
		return e.Code == "NotFoundException"
	}
	return false
}
