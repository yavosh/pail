package test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	"github.com/aws/smithy-go"
)

func (p *pail) secretsClient() *secretsmanager.Client {
	return secretsmanager.New(secretsmanager.Options{
		BaseEndpoint: new(p.endpoint), Region: testRegion, HTTPClient: p.httpClient,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: testKey, SecretAccessKey: testSecret}, nil
		}),
		RetryMaxAttempts: 1,
	})
}

func TestSecretsManagerVersions(t *testing.T) {
	p := startPail(t)
	c := p.secretsClient()
	ctx := t.Context()
	const (
		name  = "test/application"
		first = "first synthetic value"
		third = "pending synthetic value"
	)
	created, err := c.CreateSecret(ctx, &secretsmanager.CreateSecretInput{
		Name: new(name), Description: new("test application settings"), SecretString: new(first),
	})
	if err != nil {
		t.Fatal(err)
	}
	const arnPrefix = "arn:aws:secretsmanager:" + testRegion + ":000000000000:secret:" + name + "-"
	suffix, ok := strings.CutPrefix(aws.ToString(created.ARN), arnPrefix)
	if !ok || len(suffix) != 6 || aws.ToString(created.Name) != name || aws.ToString(created.VersionId) == "" {
		t.Fatalf("CreateSecret(%q) returned ARN %q, name %q, version %q", name, aws.ToString(created.ARN), aws.ToString(created.Name), aws.ToString(created.VersionId))
	}
	initial, err := c.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: new(name)}, func(o *secretsmanager.Options) {
		client := *p.httpClient
		client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
			resp, err := p.httpClient.Transport.RoundTrip(req)
			if err == nil && resp.StatusCode == http.StatusOK && resp.Header.Get("Cache-Control") != "no-store" {
				t.Error("GetSecretValue response lacks the no-store cache directive")
			}
			return resp, err
		})
		o.HTTPClient = &client
	})
	if err != nil {
		t.Fatal(err)
	}
	assertSecretValue(t, initial, created, created.VersionId, new(first), nil, "AWSCURRENT")

	binary := []byte{0xff, 0, 0x80, 'a'}
	put := secretsmanager.PutSecretValueInput{
		SecretId: created.ARN, ClientRequestToken: new("c662ac9e-9e5b-41d8-a1a6-d3623bd8c815"), SecretBinary: binary,
	}
	second, err := c.PutSecretValue(ctx, &put)
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(second.ARN) != aws.ToString(created.ARN) || aws.ToString(second.Name) != name ||
		aws.ToString(second.VersionId) != aws.ToString(put.ClientRequestToken) || !slices.Equal(second.VersionStages, []string{"AWSCURRENT"}) {
		t.Fatalf("PutSecretValue(%q) returned unexpected identity or stages %v", name, second)
	}

	pending, err := c.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{
		SecretId: new(name), SecretString: new(third), VersionStages: []string{"AWSPENDING"},
	})
	if err != nil {
		t.Fatal(err)
	}
	put.VersionStages = []string{"testing"}
	retry, err := c.PutSecretValue(ctx, &put)
	if err != nil || aws.ToString(retry.VersionId) != aws.ToString(second.VersionId) {
		t.Fatalf("retry of %q returned %v, %v", aws.ToString(second.VersionId), retry, err)
	}
	put.SecretBinary = []byte{0x01}
	_, err = c.PutSecretValue(ctx, &put)
	wantSecretsManagerError(t, err, "ResourceExistsException")

	for _, tt := range []struct {
		name    string
		id      *string
		stage   *string
		version *string
		value   *string
		binary  []byte
		wantID  *string
		want    string
	}{
		{name: "default by ARN", id: created.ARN, binary: binary, wantID: second.VersionId, want: "AWSCURRENT"},
		{name: "previous by stage", id: new(name), stage: new("AWSPREVIOUS"), value: new(first), wantID: created.VersionId, want: "AWSPREVIOUS"},
		{name: "previous by ID", id: created.ARN, version: created.VersionId, value: new(first), wantID: created.VersionId, want: "AWSPREVIOUS"},
		{name: "pending by ID and stage", id: new(name), stage: new("AWSPENDING"), version: pending.VersionId, value: new(third), wantID: pending.VersionId, want: "AWSPENDING"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := c.GetSecretValue(t.Context(), &secretsmanager.GetSecretValueInput{
				SecretId: tt.id, VersionId: tt.version, VersionStage: tt.stage,
			})
			if err != nil {
				t.Fatal(err)
			}
			assertSecretValue(t, got, created, tt.wantID, tt.value, tt.binary, tt.want)
		})
	}

	_, err = c.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: created.ARN, VersionId: created.VersionId, VersionStage: new("AWSCURRENT")})
	wantSecretsManagerError(t, err, "InvalidRequestException")
	metadata, err := c.DescribeSecret(ctx, &secretsmanager.DescribeSecretInput{SecretId: created.ARN})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(metadata.ARN) != aws.ToString(created.ARN) || aws.ToString(metadata.Name) != name ||
		aws.ToString(metadata.Description) != "test application settings" || metadata.CreatedDate == nil || metadata.LastChangedDate == nil {
		t.Fatalf("DescribeSecret(%q) returned incomplete metadata %v", name, metadata)
	}
	if metadata.KmsKeyId != nil || len(metadata.VersionIdsToStages) != 3 {
		t.Fatalf("DescribeSecret(%q) returned KMS key %v and %d versions, want no key and three versions", name, metadata.KmsKeyId, len(metadata.VersionIdsToStages))
	}
	for id, stage := range map[string]string{aws.ToString(created.VersionId): "AWSPREVIOUS", aws.ToString(second.VersionId): "AWSCURRENT", aws.ToString(pending.VersionId): "AWSPENDING"} {
		if stages := metadata.VersionIdsToStages[id]; !slices.Equal(stages, []string{stage}) {
			t.Errorf("DescribeSecret(%q) stages of version %q = %v, want [%s]", name, id, stages, stage)
		}
	}
}

func TestSecretsManagerMetadataOnly(t *testing.T) {
	c := startPail(t).secretsClient()
	ctx := t.Context()
	const name = "metadata-only"
	const tagKey, tagValue = "app:environment", "dev:test"
	created, err := c.CreateSecret(ctx, &secretsmanager.CreateSecretInput{
		Name: new(name), Tags: []types.Tag{{Key: new(tagKey), Value: new(tagValue)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.VersionId != nil {
		t.Fatalf("CreateSecret(%q) returned version %q, want none", name, aws.ToString(created.VersionId))
	}
	described, err := c.DescribeSecret(ctx, &secretsmanager.DescribeSecretInput{SecretId: new(name)})
	if err != nil || aws.ToString(described.ARN) != aws.ToString(created.ARN) || len(described.VersionIdsToStages) != 0 {
		t.Fatalf("DescribeSecret(%q) = %v, %v, want ARN with no versions", name, described, err)
	}
	if len(described.Tags) != 1 || aws.ToString(described.Tags[0].Key) != tagKey || aws.ToString(described.Tags[0].Value) != tagValue {
		t.Errorf("DescribeSecret(%q) tags = %v, want %q=%q", name, described.Tags, tagKey, tagValue)
	}
	_, err = c.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: new(name)})
	wantSecretsManagerError(t, err, "ResourceNotFoundException")
	const value = "first payload"
	written, err := c.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{SecretId: new(name), SecretString: new(value)})
	if err != nil {
		t.Fatal(err)
	}
	read, err := c.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: created.ARN})
	if err != nil {
		t.Fatal(err)
	}
	assertSecretValue(t, read, created, written.VersionId, new(value), nil, "AWSCURRENT")
}

func TestSecretsManagerCustomerKey(t *testing.T) {
	p := startPail(t)
	c, keys := p.secretsClient(), p.kmsClient()
	ctx := t.Context()
	key := mustKMSKey(t, keys)
	const name = "customer-key"
	value := bytes.Repeat([]byte{0, 0xff}, 32768)
	created, err := c.CreateSecret(ctx, &secretsmanager.CreateSecretInput{Name: new(name), KmsKeyId: key.Arn, SecretBinary: value})
	if err != nil {
		t.Fatal(err)
	}
	described, err := c.DescribeSecret(ctx, &secretsmanager.DescribeSecretInput{SecretId: new(name)})
	if err != nil || aws.ToString(described.KmsKeyId) != aws.ToString(key.Arn) {
		t.Fatalf("DescribeSecret(%q) = %v, %v, want KMS key %q", name, described, err, aws.ToString(key.Arn))
	}
	read, err := c.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: created.ARN})
	if err != nil {
		t.Fatal(err)
	}
	assertSecretValue(t, read, created, created.VersionId, nil, value, "AWSCURRENT")
	if _, err := keys.DisableKey(ctx, &kms.DisableKeyInput{KeyId: key.KeyId}); err != nil {
		t.Fatal(err)
	}
	_, err = c.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: created.ARN})
	wantSecretsManagerError(t, err, "DecryptionFailure")
	_, err = c.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{SecretId: new(name), SecretString: new("replacement")})
	wantSecretsManagerError(t, err, "EncryptionFailure")
}

func TestSecretsManagerRequestErrors(t *testing.T) {
	c := startPail(t).secretsClient()
	for _, tt := range []struct {
		name  string
		input secretsmanager.CreateSecretInput
	}{
		{name: "both value fields", input: secretsmanager.CreateSecretInput{Name: new("test"), SecretString: new("text"), SecretBinary: []byte{1}}},
		{name: "empty string", input: secretsmanager.CreateSecretInput{Name: new("test"), SecretString: new("")}},
		{name: "invalid name", input: secretsmanager.CreateSecretInput{Name: new("space is invalid")}},
		{name: "reserved tag key", input: secretsmanager.CreateSecretInput{Name: new("test"), Tags: []types.Tag{{Key: new("AWS:owner"), Value: new("user")}}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := c.CreateSecret(t.Context(), &tt.input)
			wantSecretsManagerError(t, err, "InvalidParameterException")
		})
	}
	input := &secretsmanager.GetSecretValueInput{SecretId: new("missing")}
	_, err := c.GetSecretValue(t.Context(), input)
	wantSecretsManagerError(t, err, "ResourceNotFoundException")
	_, err = c.GetSecretValue(t.Context(), input, func(o *secretsmanager.Options) {
		o.Credentials = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "invalid-test-key", SecretAccessKey: testSecret}, nil
		})
	})
	wantSecretsManagerError(t, err, "UnrecognizedClientException")
}

func assertSecretValue(t *testing.T, got *secretsmanager.GetSecretValueOutput, created *secretsmanager.CreateSecretOutput, version, value *string, binary []byte, stage string) {
	t.Helper()
	if aws.ToString(got.ARN) != aws.ToString(created.ARN) || aws.ToString(got.Name) != aws.ToString(created.Name) ||
		aws.ToString(got.VersionId) != aws.ToString(version) || !slices.Equal(got.VersionStages, []string{stage}) || got.CreatedDate == nil {
		t.Fatalf("GetSecretValue(%q) returned version %q with stages %v, want %q and [%s] with complete metadata", aws.ToString(created.Name), aws.ToString(got.VersionId), got.VersionStages, aws.ToString(version), stage)
	}
	if (got.SecretString == nil) != (value == nil) || aws.ToString(got.SecretString) != aws.ToString(value) ||
		(got.SecretBinary == nil) != (binary == nil) || !bytes.Equal(got.SecretBinary, binary) {
		t.Fatalf("GetSecretValue(%q) payload differs from the written value", aws.ToString(created.Name))
	}
}

func wantSecretsManagerError(t *testing.T, err error, code string) {
	t.Helper()
	api, ok := errors.AsType[smithy.APIError](err)
	if !ok || api.ErrorCode() != code {
		t.Fatalf("Secrets Manager error = %v, want %s", err, code)
	}
}
