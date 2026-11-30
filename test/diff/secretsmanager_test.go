package diff

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	secretFirstID  = "a0c604996ac94f24b56610d0ab05d520"
	secretSecondID = "20aa86f86a874e52a88e06def7c947c8"
	secretText     = "synthetic diff text"
	secretBinary   = "AP+AQQ=="
)

func secretsManagerStep(name, operation, body string) step {
	return step{name: name, method: http.MethodPost, service: "secretsmanager", target: "secretsmanager." + operation, body: body}
}

func secretsManagerVersionsScenario() scenario {
	const version = `{"SecretId":"{secretArn}","SecretBinary":"` + secretBinary + `","ClientRequestToken":"` + secretSecondID + `"}`
	return scenario{name: "secretsmanager-versions", check: checkSecretsManagerVersions, steps: []step{
		secretsManagerStep("create", "CreateSecret", `{"Name":"{name}","SecretString":"`+secretText+`","ClientRequestToken":"`+secretFirstID+`"}`),
		secretsManagerStep("put", "PutSecretValue", version),
		secretsManagerStep("retry", "PutSecretValue", version),
		secretsManagerStep("conflicting-retry", "PutSecretValue", `{"SecretId":"{secretArn}","SecretBinary":"YQ==","ClientRequestToken":"`+secretSecondID+`"}`),
		secretsManagerStep("describe", "DescribeSecret", `{"SecretId":"{name}"}`),
		secretsManagerStep("read-current", "GetSecretValue", `{"SecretId":"{secretArn}"}`),
		secretsManagerStep("read-previous-stage", "GetSecretValue", `{"SecretId":"{name}","VersionStage":"AWSPREVIOUS"}`),
		secretsManagerStep("read-previous-id", "GetSecretValue", `{"SecretId":"{secretArn}","VersionId":"`+secretFirstID+`"}`),
		secretsManagerStep("mismatched-selectors", "GetSecretValue", `{"SecretId":"{name}","VersionId":"`+secretFirstID+`","VersionStage":"AWSCURRENT"}`),
		secretsManagerStep("missing-secret", "GetSecretValue", `{"SecretId":"{name}-missing"}`),
	}}
}

type secretResponse struct {
	ARN, Name, VersionID string
	VersionStages        []string
	VersionIDsToStages   map[string][]string
	SecretString         *string
	SecretBinary         []byte
}

func checkSecretsManagerVersions(steps []step, responses []response) error {
	results := make(map[string]secretResponse, len(steps))
	for i, st := range steps {
		r := responses[i]
		switch st.name {
		case "conflicting-retry", "mismatched-selectors", "missing-secret":
			if r.status != http.StatusBadRequest {
				return fmt.Errorf("%s status = %d, want 400", st.name, r.status)
			}
			continue
		}
		var out secretResponse
		if r.status != http.StatusOK || json.Unmarshal(r.body, &out) != nil {
			return fmt.Errorf("%s status = %d, want a successful json response", st.name, r.status)
		}
		results[st.name] = out
	}
	created := results["create"]
	if !strings.HasPrefix(created.Name, "pail-diff-") || !matchesTestSecretARN(created.ARN, created.Name) || created.VersionID != secretFirstID {
		return errors.New("create returned an unexpected secret name, arn, or version id")
	}
	for _, name := range []string{"put", "retry", "describe", "read-current", "read-previous-stage", "read-previous-id"} {
		if got := results[name]; got.ARN != created.ARN || got.Name != created.Name {
			return fmt.Errorf("%s identifies a different secret than create", name)
		}
	}
	for _, name := range []string{"put", "retry", "read-current"} {
		if got := results[name]; got.VersionID != secretSecondID || !slices.Equal(got.VersionStages, []string{"AWSCURRENT"}) {
			return fmt.Errorf("%s returned an unexpected current version or stage", name)
		}
	}
	if current := results["read-current"]; current.SecretString != nil || !bytes.Equal(current.SecretBinary, []byte{0, 0xff, 0x80, 'A'}) {
		return errors.New("read-current did not return the written binary value")
	}
	for _, name := range []string{"read-previous-stage", "read-previous-id"} {
		got := results[name]
		if got.VersionID != secretFirstID || !slices.Equal(got.VersionStages, []string{"AWSPREVIOUS"}) ||
			got.SecretString == nil || *got.SecretString != secretText || got.SecretBinary != nil {
			return fmt.Errorf("%s did not return the previous version, stage, and written string", name)
		}
	}
	described := results["describe"]
	if described.SecretString != nil || described.SecretBinary != nil || len(described.VersionIDsToStages) != 2 ||
		!slices.Equal(described.VersionIDsToStages[secretFirstID], []string{"AWSPREVIOUS"}) ||
		!slices.Equal(described.VersionIDsToStages[secretSecondID], []string{"AWSCURRENT"}) {
		return errors.New("describe returned unexpected version stages or a secret value")
	}
	return nil
}

var secretSuffixPattern = regexp.MustCompile(`^[a-zA-Z0-9]{6}$`)

func matchesTestSecretARN(arn, name string) bool {
	accountAndResource, ok := strings.CutPrefix(arn, "arn:aws:secretsmanager:"+region+":")
	if !ok {
		return false
	}
	account, resource, _ := strings.Cut(accountAndResource, ":")
	suffix, ok := strings.CutPrefix(resource, "secret:"+name+"-")
	return len(account) == 12 && accountPattern.MatchString(account) && ok && secretSuffixPattern.MatchString(suffix)
}

func captureCreatedSecretARN(vars map[string]string, body []byte) {
	var out secretResponse
	if json.Unmarshal(body, &out) == nil && out.Name == vars["name"] && matchesTestSecretARN(out.ARN, out.Name) {
		vars["secretArn"] = out.ARN
	}
}

// maskSecretsManagerResponse keeps the wire fields while removing values and timestamps.
func maskSecretsManagerResponse(body []byte) []byte {
	var object map[string]json.RawMessage
	if json.Unmarshal(body, &object) != nil {
		return []byte(`{"response":"invalid json"}`)
	}
	for _, field := range []string{"ARN", "SecretString", "SecretBinary", "CreatedDate", "LastChangedDate", "LastAccessedDate"} {
		if _, present := object[field]; present {
			object[field] = json.RawMessage(`"<volatile>"`)
		}
	}
	result, _ := json.Marshal(object)
	return result
}

func TestSecretsManagerNormalization(t *testing.T) {
	const name = "pail-diff-normalize"
	const arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:" + name + "-aBc123"
	st := secretsManagerStep("read", "GetSecretValue", "{}")
	resp := response{status: http.StatusOK, body: []byte(`{"ARN":"` + arn + `","Name":"` + name + `","SecretString":"` + secretText + `","SecretBinary":"` + secretBinary + `","CreatedDate":1234}`)}
	got := normalizeService(st, name, resp).Body
	const want = "ARN: <volatile>\nCreatedDate: <volatile>\nName: {name}\nSecretBinary: <volatile>\nSecretString: <volatile>\n"
	if got != want {
		t.Error("Secrets Manager normalization did not preserve the expected masked fields")
	}
}

func cleanupCreatedSecret(t *testing.T, tg *target, vars map[string]string) {
	t.Helper()
	name, arn := vars["name"], vars["secretArn"]
	if !strings.HasPrefix(name, "pail-diff-") || !matchesTestSecretARN(arn, name) {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Minute)
	defer cancel()
	body, _ := json.Marshal(map[string]any{"SecretId": arn, "RecoveryWindowInDays": 7})
	r, err := tg.do(ctx, secretsManagerStep("cleanup", "DeleteSecret", string(body)), "")
	if err != nil || r.status != http.StatusOK {
		t.Errorf("schedule secrets manager cleanup: %s", failure(r, err))
	}
}
