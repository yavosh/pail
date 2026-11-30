package secret

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/yavosh/pail/internal/account"
	"github.com/yavosh/pail/internal/kms"
)

const (
	stringValue   byte = 1
	binaryValue   byte = 2
	maxValueBytes      = 65_536
)

func packValue(str *string, blob []byte) ([]byte, error) {
	if str != nil {
		if blob != nil {
			return nil, invalid("specify either secret string or secret binary")
		}
		if len(*str) == 0 || len(*str) > maxValueBytes || !utf8.ValidString(*str) {
			return nil, invalid("secret string must contain 1 to 65536 bytes of valid utf-8")
		}
		return append([]byte{stringValue}, *str...), nil
	}
	if blob == nil {
		return nil, nil
	}
	if len(blob) == 0 || len(blob) > maxValueBytes {
		return nil, invalid("secret binary must contain 1 to 65536 bytes")
	}
	return append([]byte{binaryValue}, blob...), nil
}

func (e *Engine) keyID(ctx context.Context, keyID string) (string, error) {
	if keyID == "" || keyID == defaultKeyAlias ||
		keyID == "arn:aws:kms:"+e.region+":"+account.ID+":"+defaultKeyAlias {
		return "", nil
	}
	key, err := e.keys.Describe(ctx, keyID)
	if err != nil {
		return "", kmsError(err, "EncryptionFailure", "kms key is unavailable")
	}
	if !key.Enabled {
		return "", fail("EncryptionFailure", "kms key is unavailable")
	}
	return key.ARN, nil
}

func (e *Engine) encrypt(ctx context.Context, r record, id string, value []byte, now float64) (version, error) {
	in := keyInput(r, id)
	dataKey, err := e.keys.GenerateSecretsManagerDataKey(ctx, in)
	if err != nil {
		return version{}, kmsError(err, "EncryptionFailure", "cannot wrap secret data key")
	}
	defer clear(dataKey.Plaintext)
	aead, err := newAEAD(dataKey.Plaintext)
	if err != nil {
		return version{}, err
	}
	return version{
		CreatedDate: now,
		WrappedKey:  dataKey.CiphertextBlob,
		Ciphertext:  aead.Seal(nil, nil, value, []byte(r.ARN+"\x00"+id)),
	}, nil
}

func (e *Engine) decrypt(ctx context.Context, r record, id string) ([]byte, error) {
	v := r.Versions[id]
	in := keyInput(r, id)
	in.Data = v.WrappedKey
	dataKey, err := e.keys.DecryptSecretsManagerDataKey(ctx, in)
	if err != nil {
		return nil, kmsError(err, "DecryptionFailure", "cannot unwrap secret data key")
	}
	defer clear(dataKey.Plaintext)
	aead, err := newAEAD(dataKey.Plaintext)
	if err != nil {
		return nil, err
	}
	plaintext, err := aead.Open(nil, nil, v.Ciphertext, []byte(r.ARN+"\x00"+id))
	if err != nil || len(plaintext) < 2 || (plaintext[0] != stringValue && plaintext[0] != binaryValue) {
		clear(plaintext)
		return nil, fail("DecryptionFailure", "cannot decrypt secret value")
	}
	return plaintext, nil
}

func keyInput(r record, id string) kms.CryptoInput {
	return kms.CryptoInput{
		KeyID: r.KMSKeyID,
		Context: map[string]string{
			"SecretARN":       r.ARN,
			"SecretVersionId": id,
		},
	}
}

func newAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, errors.New("invalid secret data key length")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create secret cipher: %w", err)
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func kmsError(err error, code, message string) error {
	if _, ok := errors.AsType[*kms.Error](err); ok {
		return fail(code, message)
	}
	return fmt.Errorf("secret kms operation: %w", err)
}
