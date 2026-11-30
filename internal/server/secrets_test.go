package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	"github.com/yavosh/pail/internal/config"
)

func TestSecretsManagerRequestErrors(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	creds := aws.Credentials{AccessKeyID: "AKIAPAILTEST00000000", SecretAccessKey: "pail-test-secret"}
	cfg := config.Config{AccessKeyID: creds.AccessKeyID, SecretAccessKey: creds.SecretAccessKey, Region: "us-east-1"}
	srv := httptest.NewTestServer(t, NewHandler(cfg, nil, nil, nil, nil, nil, nil))
	client := srv.Client()

	const marker = "synthetic-unlogged-value"
	tests := []struct {
		name, target, body, code string
		status                   int
		signed                   bool
	}{
		{"unsigned", "CreateSecret", `{"Name":"test","SecretString":"` + marker + `"}`,
			"MissingAuthenticationTokenException", http.StatusBadRequest, false},
		{"unknown operation", marker, `{}`, "UnknownOperationException", http.StatusBadRequest, true},
		{"malformed json", "CreateSecret", `{"SecretString":"` + marker, "SerializationException", http.StatusBadRequest, true},
		{"too large", "CreateSecret", strings.Repeat(" ", (1<<20)+1),
			"RequestEntityTooLargeException", http.StatusRequestEntityTooLarge, true},
	}
	signer := v4.NewSigner()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL, strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/x-amz-json-1.1")
			req.Header.Set("X-Amz-Target", "secretsmanager."+tt.target)
			if tt.signed {
				sum := sha256.Sum256([]byte(tt.body))
				if err := signer.SignHTTP(t.Context(), creds, req, hex.EncodeToString(sum[:]), "secretsmanager", cfg.Region, time.Now()); err != nil {
					t.Fatal(err)
				}
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != tt.status || resp.Header.Get("X-Amzn-Errortype") != tt.code {
				t.Errorf("status, error = %d, %q, want %d, %q", resp.StatusCode, resp.Header.Get("X-Amzn-Errortype"), tt.status, tt.code)
			}
			if resp.Header.Get("X-Amzn-RequestId") == "" || resp.Header.Get("Cache-Control") != "no-store" {
				t.Error("response lacks a request ID or no-store directive")
			}
			if bytes.Contains(body, []byte(marker)) {
				t.Error("response echoed the sensitive input")
			}
		})
	}
	srv.Close()
	if strings.Contains(logs.String(), marker) {
		t.Error("logs contain sensitive input")
	}
}
