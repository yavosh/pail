package kms

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/yavosh/pail/internal/vfs"
)

const secretsManagerKeyFile = "kms/secretsmanager-key.json"

func (e *Engine) loadSecretsManagerKey() error {
	var k key
	err := vfs.ReadJSON(e.fs, secretsManagerKeyFile, &k)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read secrets manager key: %w", err)
	}
	if !keyIDPattern.MatchString(k.ID) || !k.validRotation() || k.State != "Enabled" {
		return errors.New("invalid secrets manager key")
	}
	e.secretsManagerKey = &k
	return nil
}

// GenerateSecretsManagerDataKey wraps an envelope key for Secrets Manager.
// An empty key ID selects the persistent service key.
func (e *Engine) GenerateSecretsManagerDataKey(ctx context.Context, in CryptoInput) (CryptoResult, error) {
	in.secretsManagerDefault = in.KeyID == ""
	return e.GenerateDataKey(ctx, in, 32, true)
}

// DecryptSecretsManagerDataKey unwraps a Secrets Manager envelope key.
func (e *Engine) DecryptSecretsManagerDataKey(ctx context.Context, in CryptoInput) (CryptoResult, error) {
	in.secretsManagerDefault = in.KeyID == ""
	return e.Decrypt(ctx, in)
}

func (e *Engine) dataKey(in CryptoInput) (key, error) {
	if !in.secretsManagerDefault {
		return e.resolve(in.KeyID, true)
	}
	if k := e.secretsManagerKey; k != nil {
		return *k, nil
	}
	k := newKey("secrets manager service key", nil, "")
	if err := e.writeKeyFile(secretsManagerKeyFile, k); err != nil {
		return key{}, fmt.Errorf("persist secrets manager key: %w", err)
	}
	e.secretsManagerKey = &k
	return k, nil
}

func (e *Engine) ciphertextKey(id string, secretsManagerDefault bool) (key, error) {
	if !secretsManagerDefault {
		return e.resolve(id, false)
	}
	if k := e.secretsManagerKey; k != nil && k.ID == id {
		return *k, nil
	}
	return key{}, fail("NotFoundException", "key not found")
}
