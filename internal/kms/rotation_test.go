package kms

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/yavosh/pail/internal/vfs"
)

func TestLegacyMaterialSurvivesRotation(t *testing.T) {
	const id = "1234abcd-12ab-34cd-56ef-1234567890ab"
	dir := t.TempDir()
	e := openEngine(t, dir)
	material := bytes.Repeat([]byte{42}, 32)
	body := fmt.Sprintf(`{"region":"us-east-1","keys":{"%s":{"id":"%s","material":"%s","state":"Enabled"}},"aliases":{}}`,
		id, id, base64.StdEncoding.EncodeToString(material))
	if err := vfs.WriteFile(e.fs, stateFile, []byte(body)); err != nil {
		t.Fatal(err)
	}
	e = openEngine(t, dir)

	// Encode the original v1 format independently of the current engine.
	block, err := aes.NewCipher(material)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, aead.NonceSize())
	header := "pail-kms\x01" + id
	data := []byte("payload")
	aad := []byte(header + `arn:aws:kms:us-east-1:000000000000:{"test":"legacy"}`)
	old := CryptoInput{Data: aead.Seal(append([]byte(header), nonce...), nonce, data, aad), Context: map[string]string{"test": "legacy"}}
	ctx := t.Context()
	initial, err := e.Describe(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	assertDecrypt(t, e, old, data, initial.CurrentKeyMaterialID)
	if err := e.ChangeAlias(ctx, "alias/rotation", id, "CreateAlias"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.RotateKeyOnDemand(ctx, id); err != nil {
		t.Fatal(err)
	}
	active, err := e.Describe(ctx, "alias/rotation")
	if err != nil || active.KeyID != id || active.ARN != initial.ARN || active.CurrentKeyMaterialID == initial.CurrentKeyMaterialID {
		t.Fatalf("DescribeKey(alias/rotation) = %v, %v, want the original key with new material", active, err)
	}
	enc, err := e.Encrypt(ctx, CryptoInput{KeyID: id, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	versioned := CryptoInput{Data: enc.CiphertextBlob}
	if !bytes.HasPrefix(versioned.Data, []byte("pail-kms\x02")) {
		t.Fatal("encrypted payload uses the wrong format, want v2")
	}
	if _, err := e.RotateKeyOnDemand(ctx, id); err != nil {
		t.Fatal(err)
	}
	for _, engine := range []*Engine{e, openEngine(t, dir)} {
		assertDecrypt(t, engine, old, data, initial.CurrentKeyMaterialID)
		assertDecrypt(t, engine, versioned, data, active.CurrentKeyMaterialID)
	}
	for _, generation := range []uint64{0, 2, 100} {
		bad := bytes.Clone(versioned.Data)
		binary.BigEndian.PutUint64(bad[legacyHeaderSize:versionedHeaderSize], generation)
		_, err := e.Decrypt(ctx, CryptoInput{Data: bad})
		wantCode(t, err, "InvalidCiphertextException")
	}
}

func assertDecrypt(t *testing.T, e *Engine, in CryptoInput, data []byte, materialID string) {
	t.Helper()
	out, err := e.Decrypt(t.Context(), in)
	if err != nil || !bytes.Equal(out.Plaintext, data) || out.KeyMaterialID != materialID {
		t.Fatalf("Decrypt error = %v, payload matches = %v, material ID = %q, want %q",
			err, bytes.Equal(out.Plaintext, data), out.KeyMaterialID, materialID)
	}
}

func TestAutomaticRotationSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const period = 90 * 24 * time.Hour
		dir := t.TempDir()
		e := openEngine(t, dir)
		k := mustCreate(t, e)
		ctx := t.Context()
		assertRotationStatus(t, e, k.KeyID, 0, 0)
		deadline := timestamp() + period.Seconds()
		if err := e.EnableRotation(ctx, k.ARN, 90); err != nil {
			t.Fatal(err)
		}
		e = openEngine(t, dir)
		assertRotationStatus(t, e, k.KeyID, 90, deadline)
		time.Sleep(time.Hour)
		if err := e.EnableRotation(ctx, k.KeyID, 90); err != nil {
			t.Fatal(err)
		}
		if _, err := e.RotateKeyOnDemand(ctx, k.KeyID); err != nil {
			t.Fatal(err)
		}
		assertRotationStatus(t, e, k.KeyID, 90, deadline)
		time.Sleep(period - time.Hour - 20*time.Minute)
		_, err := e.RotateKeyOnDemand(ctx, k.KeyID)
		wantCode(t, err, "ConflictException")
		time.Sleep(period + 20*time.Minute)
		assertRotationStatus(t, e, k.KeyID, 90, timestamp()+period.Seconds())
		rotations, _, err := e.ListRotations(ctx, k.KeyID, "", 100, "")
		if err != nil || len(rotations) != 2 || rotations[0].Type != "ON_DEMAND" || rotations[1].Type != "AUTOMATIC" ||
			rotations[1].Date != timestamp() {
			t.Fatalf("rotations = %v, %v, want one on-demand and one automatic rotation at %v", rotations, err, timestamp())
		}
		if err := e.EnableRotation(ctx, k.KeyID, 91); err != nil {
			t.Fatal(err)
		}
		assertRotationStatus(t, e, k.KeyID, 91, timestamp()+91*secondsPerDay)
		if err := e.DisableRotation(ctx, k.KeyID); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * period)
		assertRotationStatus(t, e, k.KeyID, 0, 0)
		rotations, _, err = e.ListRotations(ctx, k.KeyID, "ROTATIONS_ONLY", 100, "")
		if err != nil || len(rotations) != 2 {
			t.Fatalf("disabled rotation history = %v, %v, want the same two rotations", rotations, err)
		}
	})
}

func TestRotationWhileKeyUnavailable(t *testing.T) {
	for _, state := range []string{"Disabled", "PendingDeletion"} {
		t.Run(state, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const period = 90 * 24 * time.Hour
				e := openEngine(t, t.TempDir())
				k := mustCreate(t, e)
				ctx := t.Context()
				deadline := timestamp() + period.Seconds()
				if err := e.EnableRotation(ctx, k.KeyID, 90); err != nil {
					t.Fatal(err)
				}
				time.Sleep(period - time.Hour)
				operation, code := "DisableKey", "DisabledException"
				if state == "PendingDeletion" {
					operation, code = "ScheduleKeyDeletion", "KMSInvalidStateException"
				}
				if _, err := e.Change(ctx, k.KeyID, operation, "", 7); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Hour)
				if state == "PendingDeletion" {
					assertRotationStatus(t, e, k.KeyID, 0, 0)
				} else {
					assertRotationStatus(t, e, k.KeyID, 90, deadline)
				}
				_, err := e.RotateKeyOnDemand(ctx, k.KeyID)
				wantCode(t, err, code)
				wantCode(t, e.EnableRotation(ctx, k.KeyID, 91), code)
				wantCode(t, e.DisableRotation(ctx, k.KeyID), code)
				rotations, _, err := e.ListRotations(ctx, k.KeyID, "", 100, "")
				if err != nil || len(rotations) != 0 {
					t.Fatalf("history while %s = %v, %v, want empty", state, rotations, err)
				}
				if state == "PendingDeletion" {
					if _, err := e.Change(ctx, k.KeyID, "CancelKeyDeletion", "", 0); err != nil {
						t.Fatal(err)
					}
					assertRotationStatus(t, e, k.KeyID, 90, deadline)
				}
				if _, err := e.Change(ctx, k.KeyID, "EnableKey", "", 0); err != nil {
					t.Fatal(err)
				}
				assertRotationStatus(t, e, k.KeyID, 90, timestamp()+period.Seconds())
				rotations, _, err = e.ListRotations(ctx, k.KeyID, "", 100, "")
				if err != nil || len(rotations) != 1 || rotations[0].Type != "AUTOMATIC" {
					t.Fatalf("history after restoring %s key = %v, %v, want one automatic rotation", state, rotations, err)
				}
			})
		})
	}
}

func assertRotationStatus(t *testing.T, e *Engine, id string, days int, deadline float64) {
	t.Helper()
	want := RotationStatus{KeyID: id, Enabled: days != 0, PeriodInDays: days, NextRotation: deadline}
	got, err := e.GetRotationStatus(t.Context(), id)
	if err != nil || got != want {
		t.Fatalf("GetKeyRotationStatus(%s) = %v, %v, want %v", id, got, err, want)
	}
}

func TestRotationQuotaAndPagination(t *testing.T) {
	dir := t.TempDir()
	e := openEngine(t, dir)
	ctx := t.Context()
	k, other := mustCreate(t, e), mustCreate(t, e)
	for i := range 25 {
		if _, err := e.RotateKeyOnDemand(ctx, k.KeyID); err != nil {
			t.Fatalf("on-demand rotation %d: %v", i+1, err)
		}
	}
	e = openEngine(t, dir)
	_, err := e.RotateKeyOnDemand(ctx, k.KeyID)
	wantCode(t, err, "LimitExceededException")
	first, marker, err := e.ListRotations(ctx, k.KeyID, "ALL_KEY_MATERIAL", 1, "")
	if err != nil || len(first) != 1 || marker == "" || first[0].KeyMaterialID != k.CurrentKeyMaterialID ||
		first[0].State != "NON_CURRENT" || first[0].Type != "" || first[0].Date != 0 {
		t.Fatalf("first generation page = %v, marker present = %t, error = %v", first, marker != "", err)
	}
	_, _, err = e.ListRotations(ctx, other.KeyID, "ALL_KEY_MATERIAL", 1, marker)
	wantCode(t, err, "InvalidMarkerException")
	_, _, err = e.ListRotations(ctx, k.KeyID, "", 1, marker)
	wantCode(t, err, "InvalidMarkerException")
	remaining, next, err := e.ListRotations(ctx, k.ARN, "ALL_KEY_MATERIAL", 100, marker)
	if err != nil || len(remaining) != 25 || next != "" || remaining[24].State != "CURRENT" {
		t.Fatalf("remaining page count = %d, marker = %q, error = %v, want 25 rotations ending with current", len(remaining), next, err)
	}
	only, _, err := e.ListRotations(ctx, k.KeyID, "", 100, "")
	if err != nil || !slices.Equal(only, remaining) {
		t.Fatalf("rotations-only history count = %d, error = %v, want identical page", len(only), err)
	}
}

func TestOpenRejectsInvalidRotationState(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*key)
	}{
		{"mixed representations", func(k *key) { k.Material = make([]byte, 32) }},
		{"invalid material length", func(k *key) { k.Generations[0].Bytes = make([]byte, 31) }},
		{"period without deadline", func(k *key) { k.RotationDays = 90 }},
		{"deadline without period", func(k *key) { k.NextRotation = 1 }},
		{"invalid rotation period", func(k *key) { k.RotationDays, k.NextRotation = 89, 1 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := openEngine(t, t.TempDir())
			metadata := mustCreate(t, e)
			next := e.snapshot()
			k := next.Keys[metadata.KeyID]
			k.migrateMaterial()
			tt.change(&k)
			next.Keys[k.ID] = k
			if err := e.commit(next); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(t.Context(), e.fs, e.region); err == nil {
				t.Fatalf("Open accepted %s, want invalid persisted key error", tt.name)
			}
		})
	}
}

func TestFailedRotationCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		e := openEngine(t, dir)
		k := mustCreate(t, e)
		ctx := t.Context()
		if _, err := e.RotateKeyOnDemand(ctx, k.KeyID); err != nil {
			t.Fatal(err)
		}
		if err := e.EnableRotation(ctx, k.KeyID, 90); err != nil {
			t.Fatal(err)
		}
		original := e.state.Keys[k.KeyID]
		original.Generations = slices.Grow(original.Generations, 1)
		e.state.Keys[k.KeyID] = original
		e.fs = &brokenTempFS{FS: e.fs, stage: "commit"}
		if _, err := e.RotateKeyOnDemand(ctx, k.KeyID); err == nil {
			t.Fatal("on-demand rotation with failed commit succeeded")
		}
		if err := e.EnableRotation(ctx, k.KeyID, 91); err == nil {
			t.Fatal("rotation schedule update with failed commit succeeded")
		}
		time.Sleep(90 * 24 * time.Hour)
		if _, err := e.Describe(ctx, k.KeyID); err == nil {
			t.Fatal("due automatic rotation with failed commit succeeded")
		}
		if spare := original.Generations[:len(original.Generations)+1][len(original.Generations)]; spare.Bytes != nil {
			t.Fatal("failed rotation wrote into the original history's backing array")
		}
		for _, engine := range []*Engine{e, openEngine(t, dir)} {
			got := engine.state.Keys[k.KeyID]
			if got.RotationDays != original.RotationDays || got.NextRotation != original.NextRotation ||
				len(got.Generations) != len(original.Generations) ||
				materialID(got.generation(got.currentGeneration()).Bytes) != materialID(original.generation(original.currentGeneration()).Bytes) {
				t.Fatal("failed commit changed material history or rotation schedule")
			}
		}
	})
}

func TestConcurrentRotationAndRewrap(t *testing.T) {
	e := openEngine(t, t.TempDir())
	k := mustCreate(t, e)
	ctx := t.Context()
	key, err := e.GenerateDataKey(ctx, CryptoInput{KeyID: k.KeyID}, 32, true)
	if err != nil {
		t.Fatal(err)
	}
	old := CryptoInput{Data: key.CiphertextBlob}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := e.RotateKeyOnDemand(ctx, k.KeyID); err != nil {
				t.Errorf("RotateKeyOnDemand: %v", err)
				return
			}
			wrapped, source, err := e.ReEncrypt(ctx, old, CryptoInput{KeyID: k.KeyID})
			if err != nil || source != k.ARN || wrapped.SourceKeyMaterialID != key.KeyMaterialID {
				t.Errorf("ReEncrypt source ARN = %q, material ID = %q, error = %v", source, wrapped.SourceKeyMaterialID, err)
				return
			}
			out, err := e.Decrypt(ctx, CryptoInput{Data: wrapped.CiphertextBlob})
			if err != nil || !bytes.Equal(out.Plaintext, key.Plaintext) || out.KeyMaterialID != wrapped.KeyMaterialID {
				t.Errorf("Decrypt rewrapped key: error = %v, data key matches = %t, material ID matches = %t",
					err, bytes.Equal(out.Plaintext, key.Plaintext), out.KeyMaterialID == wrapped.KeyMaterialID)
			}
		})
	}
	wg.Wait()
}
