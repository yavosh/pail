package test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"

	"github.com/yavosh/pail/internal/account"
)

func TestSTSGetCallerIdentity(t *testing.T) {
	p := startPail(t)
	for _, tt := range []struct {
		name      string
		creds     aws.Credentials
		errorCode string
	}{
		{"static credentials", aws.Credentials{AccessKeyID: testKey, SecretAccessKey: testSecret}, ""},
		{"unknown key", aws.Credentials{AccessKeyID: "unknown", SecretAccessKey: testSecret}, "InvalidClientTokenId"},
		{"invalid signature", aws.Credentials{AccessKeyID: testKey, SecretAccessKey: "wrong"}, "SignatureDoesNotMatch"},
		{"session token", aws.Credentials{AccessKeyID: testKey, SecretAccessKey: testSecret, SessionToken: "unsupported"}, "InvalidClientTokenId"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := sts.New(sts.Options{
				BaseEndpoint: new(p.endpoint), Region: testRegion, HTTPClient: p.httpClient, RetryMaxAttempts: 1,
				Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) { return tt.creds, nil }),
			})
			out, err := c.GetCallerIdentity(t.Context(), &sts.GetCallerIdentityInput{})
			if tt.errorCode != "" {
				api, ok := errors.AsType[smithy.APIError](err)
				if !ok || api.ErrorCode() != tt.errorCode {
					t.Fatalf("GetCallerIdentity error = %v, want %s", err, tt.errorCode)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wantARN := "arn:aws:iam::" + account.ID + ":root"
			if out == nil || aws.ToString(out.Account) != account.ID || aws.ToString(out.UserId) != account.ID || aws.ToString(out.Arn) != wantARN {
				t.Fatalf("GetCallerIdentity = %v, want account %s, user ID %s, and ARN %s", out, account.ID, account.ID, wantARN)
			}
		})
	}
}

func TestSTSQuery(t *testing.T) {
	p := startPail(t)
	const action = "Action=GetCallerIdentity&Version=2011-06-15"
	for _, tt := range []struct {
		name, method, path, body string
		status                   int
		root, code               string
	}{
		{"signed GET", http.MethodGet, "/?" + action, "", http.StatusOK, "GetCallerIdentityResponse", ""},
		{"unsupported action", http.MethodPost, "/", "Action=AssumeRole&Version=2011-06-15", http.StatusBadRequest, "ErrorResponse", "InvalidAction"},
		{"missing version", http.MethodGet, "/?Action=GetCallerIdentity", "", http.StatusBadRequest, "ErrorResponse", "MissingParameter"},
		{"oversized body", http.MethodPost, "/", action + "&Padding=" + strings.Repeat("a", 4096), http.StatusRequestEntityTooLarge, "ErrorResponse", "RequestEntityTooLarge"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), tt.method, p.endpoint+tt.path, strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			if tt.method == http.MethodPost {
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}
			sum := sha256.Sum256([]byte(tt.body))
			creds := aws.Credentials{AccessKeyID: testKey, SecretAccessKey: testSecret}
			if err := v4.NewSigner().SignHTTP(t.Context(), creds, req, hex.EncodeToString(sum[:]), "sts", testRegion, time.Now()); err != nil {
				t.Fatal(err)
			}
			res, err := p.httpClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			var body struct {
				XMLName xml.Name
				Code    string `xml:"Error>Code"`
				ID      string `xml:"RequestId"`
				MetaID  string `xml:"ResponseMetadata>RequestId"`
			}
			if err := xml.NewDecoder(res.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if res.StatusCode != tt.status || body.XMLName.Local != tt.root || body.XMLName.Space != "https://sts.amazonaws.com/doc/2011-06-15/" || body.Code != tt.code {
				t.Fatalf("STS response = %d, %v, %q, want %d, %s, %q", res.StatusCode, body.XMLName, body.Code, tt.status, tt.root, tt.code)
			}
			requestID := body.ID + body.MetaID
			if requestID == "" || requestID != res.Header.Get("x-amzn-RequestId") {
				t.Fatalf("STS request ID = %q, want header value %q", requestID, res.Header.Get("x-amzn-RequestId"))
			}
		})
	}
}
