package test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/yavosh/pail/internal/config"
	"github.com/yavosh/pail/internal/console"
)

func TestConsoleBrowse(t *testing.T) {
	p := startConfiguredPail(t, config.Config{
		Addr: "127.0.0.1:0", ConsoleAddr: "127.0.0.1:0", DataDir: t.TempDir(),
		AccessKeyID: testKey, SecretAccessKey: testSecret, Region: testRegion,
	})
	const bucket, key, contents = "console-bucket", "reports/sample%20file.txt", "sample report"
	ctx := t.Context()
	s3c := p.client(style{pathStyle: true})
	if _, err := s3c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: new(bucket)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s3c.PutObject(ctx, &s3.PutObjectInput{
		Bucket: new(bucket), Key: new(key), Body: strings.NewReader(contents), ContentType: new("text/html"),
	}); err != nil {
		t.Fatal(err)
	}

	const browse = console.Path + "browse"
	tests := []struct {
		name, method, path, body, secret, wantBody string
		status                                     int
	}{
		{"index", http.MethodGet, console.Path, "", "", "pail console", http.StatusOK},
		{"unsigned", http.MethodPost, browse, `{"service":"s3"}`, "", "rejected", http.StatusUnauthorized},
		{"invalid key", http.MethodPost, browse, `{"service":"s3"}`, "invalid-console-key", "rejected", http.StatusUnauthorized},
		{"buckets", http.MethodPost, browse, `{"service":"s3"}`, testSecret, bucket, http.StatusOK},
		{"folders", http.MethodPost, browse, `{"service":"s3","view":"bucket","name":"` + bucket + `"}`, testSecret, "reports/", http.StatusOK},
		{"objects", http.MethodPost, browse, `{"service":"s3","view":"bucket","name":"` + bucket + `","prefix":"reports/"}`, testSecret, "sample%20file.txt", http.StatusOK},
		{"download", http.MethodPost, console.Path + "download", `{"parent":"` + bucket + `","name":"` + key + `"}`, testSecret, contents, http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, header, body := consoleRequest(t, http.DefaultClient, p.consoleURL+tt.path, tt.method, tt.body, tt.secret)
			if status != tt.status || !strings.Contains(body, tt.wantBody) {
				t.Errorf("status, body = %d, %q, want %d, body containing %q", status, body, tt.status, tt.wantBody)
			}
			if header.Get("Cache-Control") != "no-store" || header.Get("Content-Security-Policy") == "" {
				t.Error("response lacks console cache and isolation headers")
			}
			if tt.name == "download" && (header.Get("Content-Type") != "application/octet-stream" || !strings.HasPrefix(header.Get("Content-Disposition"), "attachment")) {
				t.Error("download did not force an attachment")
			}
		})
	}
	status, _, _ := consoleRequest(t, p.httpClient, p.endpoint+console.Path, http.MethodGet, "", "")
	if status != http.StatusNotFound {
		t.Errorf("console path on AWS origin = %d, want 404", status)
	}
	status, _, _ = consoleRequest(t, http.DefaultClient, p.consoleURL+"/"+bucket+"/"+key, http.MethodGet, "", "")
	if status != http.StatusNotFound {
		t.Errorf("S3 object path on console origin = %d, want 404", status)
	}
}

func TestConsoleQueueAttributes(t *testing.T) {
	p := startConfiguredPail(t, config.Config{
		Addr: "127.0.0.1:0", ConsoleAddr: "127.0.0.1:0", DataDir: t.TempDir(),
		AccessKeyID: testKey, SecretAccessKey: testSecret, Region: testRegion,
	})
	q := p.sqsClient()
	url := mustQueue(t, q, "console-queue")
	if _, err := q.SendMessage(t.Context(), &sqs.SendMessageInput{QueueUrl: &url, MessageBody: new("sample message")}); err != nil {
		t.Fatal(err)
	}
	_, _, body := consoleRequest(t, http.DefaultClient, p.consoleURL+console.Path+"browse", http.MethodPost,
		`{"service":"sqs","view":"queue","name":"console-queue"}`, testSecret)
	var result struct {
		Facts []struct{ Label, Value string }
	}
	if err := json.Unmarshal([]byte(body), &result); err != nil {
		t.Fatal(err)
	}
	for _, fact := range result.Facts {
		if fact.Label == "ApproximateNumberOfMessages" && fact.Value == "1" {
			return
		}
	}
	t.Error("queue page lacks the expected visible message count of one")
}

func consoleRequest(t *testing.T, client *http.Client, url, method, body, secret string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if secret != "" {
		req.Header.Set("Content-Type", "application/json")
		hash := sha256.Sum256([]byte(body))
		creds := aws.Credentials{AccessKeyID: testKey, SecretAccessKey: secret}
		if err := v4.NewSigner().SignHTTP(t.Context(), creds, req, hex.EncodeToString(hash[:]), "pail-console", testRegion, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, string(data)
}
