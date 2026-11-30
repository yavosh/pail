package server

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strings"

	"github.com/yavosh/pail/internal/cognito"
	"github.com/yavosh/pail/internal/config"
	"github.com/yavosh/pail/internal/eventsapi"
	"github.com/yavosh/pail/internal/kmsapi"
	"github.com/yavosh/pail/internal/queue"
	"github.com/yavosh/pail/internal/s3api"
	"github.com/yavosh/pail/internal/secretapi"
	"github.com/yavosh/pail/internal/sigv4"
	"github.com/yavosh/pail/internal/snsapi"
	"github.com/yavosh/pail/internal/sqsapi"
	"github.com/yavosh/pail/internal/stsapi"
	"github.com/yavosh/pail/internal/topic"
)

// router sends each request to one service without reading the body.
type router struct {
	s3, sqs, sns, kms, sts, secrets, events http.Handler
	identity                                *cognito.Engine
}

// NewHandler routes AWS service requests to their handlers.
func NewHandler(cfg config.Config, st s3api.Store, queues sqsapi.Queues, topics *topic.Engine, keys kmsapi.Keys, identity *cognito.Engine, secrets secretapi.Secrets, events eventsapi.Events) http.Handler {
	return &router{
		s3: s3api.New(s3api.Options{
			Domain:          cfg.Domain,
			AccessKeyID:     cfg.AccessKeyID,
			SecretAccessKey: cfg.SecretAccessKey,
			Region:          cfg.Region,
			Store:           st,
			Internal:        map[string]http.Handler{"GET /_pail/sns/signing-cert.pem": signingCert(topics)},
			Notifier:        notifier{region: cfg.Region, queues: queues, topics: topics},
		}),
		sqs:      sqsapi.New(sqsapi.Options{AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey, Queues: queues}),
		sns:      snsapi.New(snsapi.Options{AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey, Topics: topics}),
		kms:      kmsapi.New(kmsapi.Options{AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey, Keys: keys}),
		sts:      stsapi.New(cfg.AccessKeyID, cfg.SecretAccessKey),
		secrets:  secretapi.New(secretapi.Options{AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey, Secrets: secrets}),
		events:   eventsapi.New(eventsapi.Options{AccessKeyID: cfg.AccessKeyID, SecretAccessKey: cfg.SecretAccessKey, Events: events}),
		identity: identity,
	}
}

// notifier delivers S3 event notifications to queues and topics by ARN.
type notifier struct {
	region string
	queues sqsapi.Queues
	topics *topic.Engine
}

// split returns the service and resource name of an ARN in pail's region and account.
func (n notifier) split(arn string) (service, name string, ok bool) {
	parts := strings.Split(arn, ":")
	if len(parts) != 6 || parts[0] != "arn" || parts[1] != "aws" || parts[3] != n.region || parts[4] != queue.Account || parts[5] == "" {
		return "", "", false
	}
	return parts[2], parts[5], parts[2] == "sqs" || parts[2] == "sns"
}

// Exists reports whether arn names a queue or topic.
func (n notifier) Exists(ctx context.Context, arn string) bool {
	service, name, ok := n.split(arn)
	switch {
	case !ok || strings.HasSuffix(name, ".fifo"):
		return false
	case service == "sqs":
		return n.queues.Lookup(ctx, name) == nil
	}
	_, err := n.topics.TopicAttributes(ctx, arn)
	return err == nil
}

// Deliver sends message to the queue or topic. It holds no engine mutex.
func (n notifier) Deliver(ctx context.Context, arn, message, baseURL string) error {
	return n.deliver(ctx, arn, message, baseURL, "Amazon S3 Notification")
}

func (n notifier) deliver(ctx context.Context, arn, message, baseURL, subject string) error {
	service, name, ok := n.split(arn)
	switch {
	case !ok:
		return errors.New("unsupported destination " + arn)
	case service == "sns":
		_, err := n.topics.Publish(ctx, topic.PublishInput{TopicARN: arn, Message: message, Subject: subject, BaseURL: baseURL})
		return err
	}
	res, err := n.queues.Send(ctx, name, []queue.SendInput{{Body: message}})
	if err == nil && len(res) == 1 {
		err = res[0].Err
	}
	return err
}

type eventTargets struct{ notifier }

var eventTargetName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)

func (t eventTargets) Supports(arn string) bool {
	service, name, ok := t.split(arn)
	return ok && (service != "sqs" || len(name) <= 80) && eventTargetName.MatchString(name)
}

func (t eventTargets) Deliver(ctx context.Context, arn, message, baseURL string) error {
	return t.deliver(ctx, arn, message, baseURL, "")
}

// signingCert serves the certificate that verifies SNS notification signatures.
// It needs no credentials, as on AWS.
func signingCert(topics *topic.Engine) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pem, err := topics.CertPEM(r.Context())
		if err != nil {
			clogServer().Error("signing certificate", "error", err)
			http.Error(w, "signing certificate unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/x-pem-file")
		_, _ = w.Write(pem)
	})
}

func (rt *router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	service := sigv4.Service(r)
	if rt.identity != nil && rt.identity.IsAuthHost(r.Host) {
		rt.serveCognito(w, r, service)
		return
	}
	switch {
	case service == "sqs":
		rt.sqs.ServeHTTP(w, r)
	case service == "sns":
		rt.sns.ServeHTTP(w, r)
	case service == "kms":
		rt.kms.ServeHTTP(w, r)
	case service == "sts":
		rt.sts.ServeHTTP(w, r)
	case service == "secretsmanager":
		rt.secrets.ServeHTTP(w, r)
	case service == "events":
		rt.events.ServeHTTP(w, r)
	case service == "" && strings.HasPrefix(r.Header.Get("X-Amz-Target"), "TrentService."):
		rt.kms.ServeHTTP(w, r)
	case service == "" && strings.HasPrefix(r.Header.Get("X-Amz-Target"), "AmazonSQS."):
		rt.sqs.ServeHTTP(w, r)
	case service == "" && strings.HasPrefix(r.Header.Get("X-Amz-Target"), secretapi.TargetPrefix):
		rt.secrets.ServeHTTP(w, r)
	case service == "" && strings.HasPrefix(r.Header.Get("X-Amz-Target"), eventsapi.TargetPrefix):
		rt.events.ServeHTTP(w, r)
	case service == "" && snsLink(r):
		rt.sns.ServeHTTP(w, r)
	default:
		rt.s3.ServeHTTP(w, r)
	}
}

func (rt *router) serveCognito(w http.ResponseWriter, r *http.Request, service string) {
	if service != "" && service != "cognito-idp" {
		http.NotFound(w, r)
		return
	}
	switch r.URL.EscapedPath() {
	case "/":
		rt.identity.ServeAPI(w, r)
	case "/oauth2/authorize", "/oauth2/token", "/oauth2/idpresponse", "/oauth2/mock-login":
		rt.identity.ServeBrowser(w, r)
	default:
		if !rt.identity.ServeDiscovery(w, r) {
			http.NotFound(w, r)
		}
	}
}

// snsLink reports whether r is a link from an SNS message: an unsigned GET of
// "/" that confirms a subscription or unsubscribes. It reads only the query.
func snsLink(r *http.Request) bool {
	if r.Method != http.MethodGet || r.URL.Path != "/" {
		return false
	}
	action := r.URL.Query().Get("Action")
	return action == "ConfirmSubscription" || action == "Unsubscribe"
}
