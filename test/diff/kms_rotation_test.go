package diff

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
)

func kmsRotationScenario() scenario {
	history := kmsStep("history", "ListKeyRotations", `{"KeyId":"{keyId}"}`)
	history.awaitRotation = true
	return scenario{name: "kms-rotation", check: checkKMSRotation, steps: []step{
		kmsStep("create", "CreateKey", `{}`),
		kmsStep("original-data-key", "GenerateDataKey", `{"KeyId":"{keyId}","KeySpec":"AES_256","EncryptionContext":{"purpose":"original"}}`),
		kmsStep("enable", "EnableKeyRotation", `{"KeyId":"{keyId}","RotationPeriodInDays":90}`),
		kmsStep("scheduled", "GetKeyRotationStatus", `{"KeyId":"{keyId}"}`),
		kmsStep("enable-same-period", "EnableKeyRotation", `{"KeyId":"{keyId}","RotationPeriodInDays":90}`),
		kmsStep("schedule-after-same-period", "GetKeyRotationStatus", `{"KeyId":"{keyId}"}`),
		kmsStep("change-period", "EnableKeyRotation", `{"KeyId":"{keyId}","RotationPeriodInDays":91}`),
		kmsStep("schedule-after-period-change", "GetKeyRotationStatus", `{"KeyId":"{keyId}"}`),
		kmsStep("rotate", "RotateKeyOnDemand", `{"KeyId":"{keyId}"}`),
		history,
		kmsStep("current", "DescribeKey", `{"KeyId":"{keyId}"}`),
		kmsStep("decrypt-old", "Decrypt", `{"CiphertextBlob":"{kmsCiphertext}","EncryptionContext":{"purpose":"original"}}`),
		kmsStep("rewrap", "ReEncrypt", `{"CiphertextBlob":"{kmsCiphertext}","SourceKeyId":"{keyId}","DestinationKeyId":"{keyId}","SourceEncryptionContext":{"purpose":"original"},"DestinationEncryptionContext":{"purpose":"rewrapped"}}`),
		kmsStep("decrypt-rewrapped", "Decrypt", `{"CiphertextBlob":"{kmsCiphertext}","EncryptionContext":{"purpose":"rewrapped"}}`),
		kmsStep("schedule-after-rotation", "GetKeyRotationStatus", `{"KeyId":"{keyId}"}`),
		kmsStep("disable", "DisableKeyRotation", `{"KeyId":"{keyId}"}`),
		kmsStep("disabled", "GetKeyRotationStatus", `{"KeyId":"{keyId}"}`),
	}}
}

type kmsRotationResponse struct {
	KeyID                    string `json:"KeyId"`
	SourceKeyID              string `json:"SourceKeyId"`
	KeyMaterialID            string `json:"KeyMaterialId"`
	SourceKeyMaterialID      string `json:"SourceKeyMaterialId"`
	DestinationKeyMaterialID string `json:"DestinationKeyMaterialId"`
	KeyMetadata              struct {
		ARN                  string `json:"Arn"`
		KeyID                string `json:"KeyId"`
		CurrentKeyMaterialID string `json:"CurrentKeyMaterialId"`
	}
	Plaintext            []byte
	KeyRotationEnabled   bool
	RotationPeriodInDays int
	NextRotationDate     float64
	Rotations            []struct {
		KeyID            string `json:"KeyId"`
		KeyMaterialID    string `json:"KeyMaterialId"`
		KeyMaterialState string
		RotationType     string
	}
}

// awaitKMSRotation polls only when recording AWS's asynchronous rotation.
func awaitKMSRotation(ctx context.Context, tg *target, st step, resp response) (response, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for resp.status == http.StatusOK {
		var result kmsRotationResponse
		if err := json.Unmarshal(resp.body, &result); err != nil {
			return response{}, fmt.Errorf("decode rotation history: %w", err)
		}
		if len(result.Rotations) != 0 {
			return resp, nil
		}
		select {
		case <-ctx.Done():
			return response{}, fmt.Errorf("wait for kms rotation: %w", ctx.Err())
		case <-ticker.C:
		}
		var err error
		resp, err = tg.do(ctx, st, "")
		if err != nil {
			return response{}, err
		}
	}
	return resp, nil
}

func checkKMSRotation(steps []step, responses []response) error {
	results := make(map[string]kmsRotationResponse, len(steps))
	for i, st := range steps {
		resp := responses[i]
		if resp.status != http.StatusOK {
			return fmt.Errorf("%s answered %d, want 200", st.name, resp.status)
		}
		if len(resp.body) == 0 {
			continue
		}
		var result kmsRotationResponse
		if err := json.Unmarshal(resp.body, &result); err != nil {
			return fmt.Errorf("decode %s: %w", st.name, err)
		}
		results[st.name] = result
	}
	created, current := results["create"].KeyMetadata, results["current"].KeyMetadata
	first, latest := created.CurrentKeyMaterialID, current.CurrentKeyMaterialID
	if created.KeyID == "" || current.KeyID != created.KeyID || created.ARN == "" || current.ARN != created.ARN ||
		first == "" || latest == "" || latest == first {
		return errors.New("rotation changed the key identity or did not change material")
	}
	history := results["history"].Rotations
	if len(history) != 1 || history[0].KeyMaterialID != latest || history[0].RotationType != "ON_DEMAND" ||
		history[0].KeyMaterialState != "CURRENT" || (history[0].KeyID != created.KeyID && history[0].KeyID != created.ARN) {
		return errors.New("history does not contain the current on-demand rotation")
	}
	source := results["original-data-key"]
	old, rewrapped := results["decrypt-old"], results["decrypt-rewrapped"]
	if len(source.Plaintext) != 32 || !bytes.Equal(source.Plaintext, old.Plaintext) || !bytes.Equal(source.Plaintext, rewrapped.Plaintext) ||
		source.KeyMaterialID != first || old.KeyMaterialID != first || rewrapped.KeyMaterialID != latest {
		return errors.New("rewrapping did not preserve data-key bytes across material generations")
	}
	rewrap := results["rewrap"]
	if rewrap.KeyID != created.ARN || rewrap.SourceKeyID != created.ARN ||
		rewrap.SourceKeyMaterialID != first || rewrap.DestinationKeyMaterialID != latest || len(rewrap.Plaintext) != 0 {
		return errors.New("rewrapping returned unexpected identifiers or plaintext")
	}
	scheduled := results["scheduled"]
	if !scheduled.KeyRotationEnabled || scheduled.RotationPeriodInDays != 90 || scheduled.NextRotationDate <= 0 {
		return errors.New("enabling 90-day rotation did not set a deadline")
	}
	same := results["schedule-after-same-period"]
	if !same.KeyRotationEnabled || same.RotationPeriodInDays != 90 || same.NextRotationDate != scheduled.NextRotationDate {
		return errors.New("enabling the same rotation period changed the schedule")
	}
	changed := results["schedule-after-period-change"]
	if !changed.KeyRotationEnabled || changed.RotationPeriodInDays != 91 || changed.NextRotationDate <= scheduled.NextRotationDate {
		return errors.New("changing to a 91-day period did not set a later deadline")
	}
	after := results["schedule-after-rotation"]
	if !after.KeyRotationEnabled || after.RotationPeriodInDays != 91 || after.NextRotationDate != changed.NextRotationDate {
		return errors.New("on-demand rotation changed the updated automatic schedule")
	}
	if results["disabled"].KeyRotationEnabled {
		return errors.New("disabling automatic rotation left it enabled")
	}
	return nil
}
