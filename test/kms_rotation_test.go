package test

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/kms/types"
)

func TestKMSRotationAPI(t *testing.T) {
	c := startPail(t).kmsClient()
	ctx := t.Context()
	k := mustKMSKey(t, c)
	original := aws.ToString(k.CurrentKeyMaterialId)
	if original == "" {
		t.Fatal("CreateKey returned no material ID")
	}
	status, err := c.GetKeyRotationStatus(ctx, &kms.GetKeyRotationStatusInput{KeyId: k.KeyId})
	if err != nil || status.KeyRotationEnabled || status.NextRotationDate != nil || aws.ToString(status.KeyId) != aws.ToString(k.KeyId) {
		t.Fatalf("initial rotation status = %v, %v, want disabled without a deadline", status, err)
	}
	if _, err := c.EnableKeyRotation(ctx, &kms.EnableKeyRotationInput{KeyId: k.Arn}); err != nil {
		t.Fatal(err)
	}
	status, err = c.GetKeyRotationStatus(ctx, &kms.GetKeyRotationStatusInput{KeyId: k.KeyId})
	if err != nil || !status.KeyRotationEnabled || status.NextRotationDate == nil || aws.ToInt32(status.RotationPeriodInDays) != 365 {
		t.Fatalf("enabled rotation status = %v, %v, want a 365-day schedule", status, err)
	}
	for _, days := range []int32{0, 89, 2561} {
		_, err := c.EnableKeyRotation(ctx, &kms.EnableKeyRotationInput{KeyId: k.KeyId, RotationPeriodInDays: aws.Int32(days)})
		wantKMSError(t, err, "ValidationException")
	}
	rotation, err := c.RotateKeyOnDemand(ctx, &kms.RotateKeyOnDemandInput{KeyId: k.Arn})
	if err != nil || aws.ToString(rotation.KeyId) != aws.ToString(k.KeyId) {
		t.Fatalf("RotateKeyOnDemand = %v, %v, want the original key ID", rotation, err)
	}
	after, err := c.GetKeyRotationStatus(ctx, &kms.GetKeyRotationStatusInput{KeyId: k.KeyId})
	if err != nil || after.NextRotationDate == nil || !after.NextRotationDate.Equal(*status.NextRotationDate) {
		t.Fatalf("rotation status after on-demand rotation = %v, %v, want original deadline", after, err)
	}
	history, err := c.ListKeyRotations(ctx, &kms.ListKeyRotationsInput{KeyId: k.KeyId})
	if err != nil || len(history.Rotations) != 1 || history.Rotations[0].RotationType != "ON_DEMAND" ||
		history.Rotations[0].RotationDate == nil || history.Rotations[0].KeyMaterialState != "CURRENT" ||
		aws.ToString(history.Rotations[0].KeyMaterialId) == original {
		t.Fatalf("rotation history = %v, %v, want one current on-demand rotation", history, err)
	}
	all, err := c.ListKeyRotations(ctx, &kms.ListKeyRotationsInput{KeyId: k.KeyId, IncludeKeyMaterial: "ALL_KEY_MATERIAL"})
	if err != nil || len(all.Rotations) != 2 || aws.ToString(all.Rotations[0].KeyMaterialId) != original ||
		all.Rotations[0].RotationDate != nil || all.Rotations[0].KeyMaterialState != "NON_CURRENT" {
		t.Fatalf("all material = %v, %v, want initial noncurrent material and one rotation", all, err)
	}
	if _, err := c.DisableKeyRotation(ctx, &kms.DisableKeyRotationInput{KeyId: k.KeyId}); err != nil {
		t.Fatal(err)
	}
	after, err = c.GetKeyRotationStatus(ctx, &kms.GetKeyRotationStatusInput{KeyId: k.KeyId})
	if err != nil || after.KeyRotationEnabled || after.NextRotationDate != nil {
		t.Fatalf("disabled rotation status = %v, %v, want no schedule", after, err)
	}
}

func TestKMSRewrapDataKeyAfterRotation(t *testing.T) {
	c := startPail(t).kmsClient()
	ctx := t.Context()
	source, other := mustKMSKey(t, c), mustKMSKey(t, c)
	sourceContext := map[string]string{"purpose": "old"}
	destinationContext := map[string]string{"purpose": "new"}
	dataKey, err := c.GenerateDataKey(ctx, &kms.GenerateDataKeyInput{
		KeyId: source.KeyId, KeySpec: types.DataKeySpecAes256, EncryptionContext: sourceContext,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("application payload")
	sealed := dataKeyCipher(t, dataKey.Plaintext).Seal(nil, nil, payload, nil)
	if _, err := c.RotateKeyOnDemand(ctx, &kms.RotateKeyOnDemandInput{KeyId: source.KeyId}); err != nil {
		t.Fatal(err)
	}
	current, err := c.DescribeKey(ctx, &kms.DescribeKeyInput{KeyId: source.KeyId})
	if err != nil {
		t.Fatal(err)
	}
	if prior, active := aws.ToString(dataKey.KeyMaterialId), aws.ToString(current.KeyMetadata.CurrentKeyMaterialId); prior == "" || active == "" || prior == active {
		t.Fatal("DescribeKey did not report a new material ID")
	}
	generated, err := c.GenerateDataKeyWithoutPlaintext(ctx, &kms.GenerateDataKeyWithoutPlaintextInput{
		KeyId: source.KeyId, KeySpec: types.DataKeySpecAes256,
	})
	if err != nil || aws.ToString(generated.KeyMaterialId) != aws.ToString(current.KeyMetadata.CurrentKeyMaterialId) {
		t.Fatalf("GenerateDataKeyWithoutPlaintext error = %v, want current material ID", err)
	}
	old, err := c.Decrypt(ctx, &kms.DecryptInput{CiphertextBlob: dataKey.CiphertextBlob, EncryptionContext: sourceContext})
	if err != nil || !bytes.Equal(old.Plaintext, dataKey.Plaintext) || aws.ToString(old.KeyMaterialId) != aws.ToString(dataKey.KeyMaterialId) {
		t.Fatalf("Decrypt using historical material error = %v, want original bytes and material ID", err)
	}
	for _, tt := range []struct {
		name string
		dest *types.KeyMetadata
	}{
		{"same key", current.KeyMetadata},
		{"another key", other},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			wrapped, err := c.ReEncrypt(ctx, &kms.ReEncryptInput{
				CiphertextBlob: dataKey.CiphertextBlob, SourceKeyId: source.KeyId, DestinationKeyId: tt.dest.KeyId,
				SourceEncryptionContext: sourceContext, DestinationEncryptionContext: destinationContext,
			})
			if err != nil {
				t.Fatal(err)
			}
			if aws.ToString(wrapped.SourceKeyId) != aws.ToString(source.Arn) ||
				aws.ToString(wrapped.KeyId) != aws.ToString(tt.dest.Arn) ||
				aws.ToString(wrapped.SourceKeyMaterialId) != aws.ToString(dataKey.KeyMaterialId) ||
				aws.ToString(wrapped.DestinationKeyMaterialId) != aws.ToString(tt.dest.CurrentKeyMaterialId) {
				t.Fatal("ReEncrypt did not identify the original source and current destination material")
			}
			_, err = c.Decrypt(ctx, &kms.DecryptInput{CiphertextBlob: wrapped.CiphertextBlob, EncryptionContext: sourceContext})
			wantKMSError(t, err, "InvalidCiphertextException")
			decrypted, err := c.Decrypt(ctx, &kms.DecryptInput{CiphertextBlob: wrapped.CiphertextBlob, EncryptionContext: destinationContext})
			if err != nil || !bytes.Equal(dataKey.Plaintext, decrypted.Plaintext) {
				t.Fatalf("Decrypt rewrapped data key error = %v, want original data-key bytes", err)
			}
			got, err := dataKeyCipher(t, decrypted.Plaintext).Open(nil, nil, sealed, nil)
			if err != nil || !bytes.Equal(payload, got) {
				t.Fatalf("Open application payload error = %v, want original application payload", err)
			}
		})
	}
}

func dataKeyCipher(t *testing.T, material []byte) cipher.AEAD {
	t.Helper()
	block, err := aes.NewCipher(material)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	return aead
}
