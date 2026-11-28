package server

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRouter(t *testing.T) {
	const auth = "AWS4-HMAC-SHA256 Credential=AKID/20261009/us-east-1/%s/aws4_request, SignedHeaders=host, Signature=abc"
	named := func(name string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(name)) })
	}
	rt := &router{s3: named("s3"), sqs: named("sqs"), sns: named("sns"), kms: named("kms"), sts: named("sts")}

	tests := []struct {
		name, method, target, authorization, amzTarget, want string
	}{
		{"sqs scope", "", "/", fmt.Sprintf(auth, "sqs"), "", "sqs"},
		{"sns scope", "", "/", fmt.Sprintf(auth, "sns"), "", "sns"},
		{"kms scope", "", "/", fmt.Sprintf(auth, "kms"), "", "kms"},
		{"sts scope", "", "/", fmt.Sprintf(auth, "sts"), "", "sts"},
		{"unsigned kms target", "", "/", "", "TrentService.CreateKey", "kms"},
		{"s3 scope with kms target", "", "/", fmt.Sprintf(auth, "s3"), "TrentService.CreateKey", "s3"},
		{"s3 scope", "", "/b/k", fmt.Sprintf(auth, "s3"), "", "s3"},
		{"other scope", "", "/", fmt.Sprintf(auth, "ec2"), "", "s3"},
		{"unsigned sqs target", "", "/", "", "AmazonSQS.ListQueues", "sqs"},
		{"unsigned root", "", "/", "", "", "s3"},
		{"presigned s3", "", "/b/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKID%2F20261009%2Fus-east-1%2Fs3%2Faws4_request", "", "", "s3"},
		{"credential without algorithm", "", "/b/k?AWSAccessKeyId=AKID&Signature=x&Expires=1&X-Amz-Credential=a/b/c/sqs/d", "", "", "s3"},
		{"health", "", "/_pail/health", "", "", "s3"},
		{"unsigned confirm link", "", "/?Action=ConfirmSubscription&TopicArn=a&Token=t", "", "", "sns"},
		{"unsigned unsubscribe link", "", "/?Action=Unsubscribe&SubscriptionArn=a", "", "", "sns"},
		{"unsigned publish link", "", "/?Action=Publish", "", "", "s3"},
		{"unsigned POST with an action", http.MethodPost, "/?Action=Unsubscribe", "", "", "s3"},
		{"unsigned bucket link", "", "/bucket?Action=Unsubscribe", "", "", "s3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(context.Background(), cmp.Or(tt.method, http.MethodGet), tt.target, nil)
			if tt.authorization != "" {
				r.Header.Set("Authorization", tt.authorization)
			}
			if tt.amzTarget != "" {
				r.Header.Set("X-Amz-Target", tt.amzTarget)
			}
			w := httptest.NewRecorder()
			rt.ServeHTTP(w, r)
			if got := w.Body.String(); got != tt.want {
				t.Errorf("route(%q, %q, %q) = %q, want %q", tt.target, tt.authorization, tt.amzTarget, got, tt.want)
			}
		})
	}
}
