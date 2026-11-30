package secret

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/yavosh/pail/internal/kms"
	"github.com/yavosh/pail/internal/vfs"
	"github.com/yavosh/pail/internal/vfs/localdisk"
)

const testRegion = "us-east-1"

func TestEncryptedPersistence(t *testing.T) {
	dir := t.TempDir()
	disk := openDisk(t, dir)
	e, keys := openEngine(t, disk)
	ctx := t.Context()
	name := "/tests/persistence"
	text := "pail fixture: encryption at rest"
	created := createSecret(t, e, CreateInput{Name: name, SecretString: &text})
	r := e.records[name]
	version := r.Versions[created.VersionID]
	raw, err := vfs.ReadFile(disk, secretFile(name))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(text)) || bytes.Contains(raw, []byte(base64.StdEncoding.EncodeToString([]byte(text)))) {
		t.Fatal("stored secret record contains the original text")
	}
	in := keyInput(r, created.VersionID)
	in.Data = version.WrappedKey
	wrapped, err := keys.DecryptSecretsManagerDataKey(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(wrapped.Plaintext)
	if bytes.Contains(raw, []byte(base64.StdEncoding.EncodeToString(wrapped.Plaintext))) {
		t.Fatal("stored secret record contains the plaintext data key")
	}
	if _, err := keys.Decrypt(ctx, in); err == nil {
		t.Fatal("public kms decrypt accepted the service-owned key")
	}
	if _, err := keys.Describe(ctx, wrapped.KeyID); err == nil {
		t.Fatal("public kms describe accepted the service-owned key")
	}
	visible, _, err := keys.ListKeys(ctx, 100, "")
	if err != nil || len(visible) != 0 {
		t.Errorf("public kms found %d keys with error %v, want no keys", len(visible), err)
	}
	for _, file := range []string{secretFile(name), "kms/secretsmanager-key.json"} {
		info, err := disk.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Errorf("permissions of %s = %o, want 600", file, got)
		}
	}

	binary := bytes.Repeat([]byte{0, 0xff, 0x11, 0x42}, maxValueBytes/4)
	put := putSecret(t, e, PutInput{SecretID: name, SecretBinary: binary})
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}

	e, _ = openEngine(t, openDisk(t, dir))
	current := getSecret(t, e, GetInput{SecretID: created.ARN})
	if current.VersionID != put.VersionID || !bytes.Equal(current.SecretBinary, binary) || current.SecretString != nil {
		t.Fatal("reopened secret did not contain the current binary version")
	}
	previous := getSecret(t, e, GetInput{SecretID: name, VersionStage: new(previousStage)})
	if previous.VersionID != created.VersionID || previous.SecretString == nil || *previous.SecretString != text {
		t.Fatal("reopened secret did not contain the previous string version")
	}
}

func TestSecretVersionContext(t *testing.T) {
	e, _ := openEngine(t, openDisk(t, t.TempDir()))
	create := createSecret(t, e, CreateInput{Name: "first", SecretString: new("first fixture")})
	put := putSecret(t, e, PutInput{SecretID: create.Name, SecretString: new("second fixture")})
	other := createSecret(t, e, CreateInput{Name: "other", SecretString: new("other fixture")})

	r := e.records[create.Name]
	current := r.Versions[put.VersionID]
	previous := r.Versions[create.VersionID]
	otherVersion := e.records[other.Name].Versions[other.VersionID]
	for _, tc := range []struct {
		name    string
		version version
	}{
		{"other version", previous},
		{"other secret", otherVersion},
		{"other payload", version{WrappedKey: current.WrappedKey, Ciphertext: previous.Ciphertext}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r.Versions[put.VersionID] = tc.version
			_, err := e.Get(t.Context(), GetInput{SecretID: create.Name})
			requireCode(t, err, "DecryptionFailure")
		})
	}
}

func TestFailedWritePreservesStages(t *testing.T) {
	for _, step := range []string{"write", "commit"} {
		t.Run(step, func(t *testing.T) {
			dir := t.TempDir()
			disk := openDisk(t, dir)
			fsys := &failingFS{FS: disk}
			e, _ := openEngine(t, fsys)
			created := createSecret(t, e, CreateInput{Name: "write-test", SecretString: new("before failure")})
			input := PutInput{
				SecretID: created.Name, SecretString: new("after retry"), ClientRequestToken: new(strings.Repeat("b", 32)),
			}
			fsys.step = step
			if _, err := e.Put(t.Context(), input); !errors.Is(err, fs.ErrPermission) {
				t.Fatalf("failed put error = %v, want permission error", err)
			}
			again, _ := openEngine(t, fsys)
			for _, engine := range []*Engine{e, again} {
				got := getSecret(t, engine, GetInput{SecretID: created.Name})
				if got.VersionID != created.VersionID || !slices.Equal(got.VersionStages, []string{currentStage}) {
					t.Errorf("current after failure = %s %v, want %s [%s]", got.VersionID, got.VersionStages, created.VersionID, currentStage)
				}
				_, err := engine.Get(t.Context(), GetInput{SecretID: created.Name, VersionID: input.ClientRequestToken})
				requireCode(t, err, "ResourceNotFoundException")
			}
			fsys.step = ""
			got := putSecret(t, e, input)
			if got.VersionID != *input.ClientRequestToken {
				t.Errorf("retry put version = %s, want %s", got.VersionID, *input.ClientRequestToken)
			}
		})
	}
}

func TestStageTransferAndRetry(t *testing.T) {
	e, _ := openEngine(t, openDisk(t, t.TempDir()))
	const name = "stage-test"
	created := createSecret(t, e, CreateInput{Name: name})
	if created.VersionID != "" {
		t.Fatalf("metadata-only create version = %q, want empty", created.VersionID)
	}

	first := PutInput{
		SecretID: name, SecretString: new("first example"), ClientRequestToken: new(strings.Repeat("a", 32)),
		VersionStages: []string{"candidate"},
	}
	one := putSecret(t, e, first)
	wantStages(t, one, []string{currentStage, "candidate"})

	two := putSecret(t, e, PutInput{
		SecretID: name, SecretString: new("second example"), VersionStages: []string{"candidate"},
	})
	wantStages(t, two, []string{"candidate"})
	first.VersionStages = []string{currentStage, "ignored"}
	wantStages(t, putSecret(t, e, first), []string{currentStage})

	first.SecretString = nil
	first.SecretBinary = []byte("first example")
	_, err := e.Put(t.Context(), first)
	requireCode(t, err, "ResourceExistsException")
	three := putSecret(t, e, PutInput{SecretID: name, SecretString: new("third example")})

	for _, tc := range []struct {
		stage, id string
	}{
		{currentStage, three.VersionID},
		{previousStage, one.VersionID},
		{"candidate", two.VersionID},
	} {
		got := getSecret(t, e, GetInput{SecretID: name, VersionStage: &tc.stage, VersionID: &tc.id})
		if got.VersionID != tc.id {
			t.Errorf("stage %s version = %s, want %s", tc.stage, got.VersionID, tc.id)
		}
	}
}

func TestVersionLimitAndPruning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := &failingFS{FS: openDisk(t, t.TempDir())}
		e, _ := openEngine(t, fsys)
		const name = "version-limit"
		createSecret(t, e, CreateInput{Name: name})
		kept := putSecret(t, e, PutInput{SecretID: name, SecretString: new("labeled"), VersionStages: []string{"keep"}})
		time.Sleep(time.Millisecond)
		oldest := putSecret(t, e, PutInput{SecretID: name, SecretString: new("oldest unlabeled")})
		time.Sleep(time.Millisecond)
		next := putSecret(t, e, PutInput{SecretID: name, SecretString: new("next oldest")})
		for range maxVersions - 3 {
			putSecret(t, e, PutInput{SecretID: name, SecretString: new("more recent")})
		}
		in := PutInput{SecretID: name, SecretString: new("one too many"), ClientRequestToken: new(strings.Repeat("f", 32))}
		_, err := e.Put(t.Context(), in)
		requireCode(t, err, "LimitExceededException")

		time.Sleep(24 * time.Hour)
		fsys.step = "commit"
		if _, err := e.Put(t.Context(), in); !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("pruning put error = %v, want permission error", err)
		}
		reopened, _ := openEngine(t, fsys)
		for _, engine := range []*Engine{e, reopened} {
			getSecret(t, engine, GetInput{SecretID: name, VersionID: &oldest.VersionID})
			_, err := engine.Get(t.Context(), GetInput{SecretID: name, VersionID: in.ClientRequestToken})
			requireCode(t, err, "ResourceNotFoundException")
		}
		fsys.step = ""
		putSecret(t, reopened, in)
		persisted, _ := openEngine(t, fsys)
		_, err = persisted.Get(t.Context(), GetInput{SecretID: name, VersionID: &oldest.VersionID})
		requireCode(t, err, "ResourceNotFoundException")
		getSecret(t, persisted, GetInput{SecretID: name, VersionID: &next.VersionID})
		getSecret(t, persisted, GetInput{SecretID: name, VersionID: &kept.VersionID, VersionStage: new("keep")})
		getSecret(t, persisted, GetInput{SecretID: name, VersionID: in.ClientRequestToken, VersionStage: new(currentStage)})
	})
}

func TestStagingLabelLimit(t *testing.T) {
	e, _ := openEngine(t, openDisk(t, t.TempDir()))
	const name = "stage-limit"
	createSecret(t, e, CreateInput{Name: name})
	stages := make([]string, maxStages-1)
	for i := range stages {
		stages[i] = fmt.Sprintf("label-%02d", i)
	}
	first := putSecret(t, e, PutInput{SecretID: name, SecretString: new("first"), VersionStages: stages})
	_, err := e.Put(t.Context(), PutInput{SecretID: name, SecretString: new("second"), VersionStages: []string{"extra"}})
	requireCode(t, err, "LimitExceededException")
	wantStages(t, getSecret(t, e, GetInput{SecretID: name, VersionID: &first.VersionID}).VersionResult, append([]string{currentStage}, stages...))
	_, err = e.Get(t.Context(), GetInput{SecretID: name, VersionStage: new("extra")})
	requireCode(t, err, "ResourceNotFoundException")
}

func TestConfiguredAliasPinsKey(t *testing.T) {
	e, keys := openEngine(t, openDisk(t, t.TempDir()))
	ctx := t.Context()
	first, err := keys.Create(ctx, kms.CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	const alias = "alias/test-secrets-key"
	if err := keys.ChangeAlias(ctx, alias, first.ARN, "CreateAlias"); err != nil {
		t.Fatal(err)
	}
	created := createSecret(t, e, CreateInput{Name: "alias-test", KMSKeyID: alias, SecretString: new("old value")})
	second, err := keys.Create(ctx, kms.CreateInput{})
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.ChangeAlias(ctx, alias, second.ARN, "UpdateAlias"); err != nil {
		t.Fatal(err)
	}
	metadata, err := e.Describe(ctx, created.Name)
	if err != nil {
		t.Fatal(err)
	}
	if metadata.KMSKeyID != first.ARN {
		t.Errorf("describe key = %s, want original arn %s", metadata.KMSKeyID, first.ARN)
	}
	putSecret(t, e, PutInput{SecretID: created.Name, SecretString: new("new value")})
	previous := getSecret(t, e, GetInput{SecretID: created.Name, VersionStage: new(previousStage)})
	if previous.VersionID != created.VersionID || previous.SecretString == nil || *previous.SecretString != "old value" {
		t.Fatal("retargeting the alias changed the original secret version")
	}
	if _, err := keys.Change(ctx, first.ARN, "DisableKey", "", 0); err != nil {
		t.Fatal(err)
	}
	_, err = e.Get(ctx, GetInput{SecretID: created.Name})
	requireCode(t, err, "DecryptionFailure")
	_, err = e.Put(ctx, PutInput{SecretID: created.Name, SecretString: new("rejected value")})
	requireCode(t, err, "EncryptionFailure")
}

func TestCreateRetry(t *testing.T) {
	e, _ := openEngine(t, openDisk(t, t.TempDir()))
	input := CreateInput{
		Name: "create-retry", SecretString: new("original sample"), ClientRequestToken: new(strings.Repeat("a", 32)),
	}
	created := createSecret(t, e, input)
	current := putSecret(t, e, PutInput{SecretID: input.Name, SecretString: new("current sample")})
	retry := createSecret(t, e, input)
	if retry.ARN != created.ARN || retry.VersionID != created.VersionID {
		t.Errorf("retry = %s %s, want %s %s", retry.ARN, retry.VersionID, created.ARN, created.VersionID)
	}
	input.SecretString = new("conflicting sample")
	_, err := e.Create(t.Context(), input)
	requireCode(t, err, "ResourceExistsException")
	got := getSecret(t, e, GetInput{SecretID: input.Name})
	if got.VersionID != current.VersionID {
		t.Errorf("current = %s, want %s", got.VersionID, current.VersionID)
	}
}

type failingFS struct {
	FS
	step string
}

func (f *failingFS) CreatePrivateTemp() (vfs.TempFile, error) {
	file, err := f.FS.CreatePrivateTemp()
	if err != nil {
		return nil, err
	}
	return &failingTemp{TempFile: file, step: f.step}, nil
}

type failingTemp struct {
	vfs.TempFile
	step string
}

func (f *failingTemp) Write(b []byte) (int, error) {
	if f.step == "write" {
		return 0, fs.ErrPermission
	}
	return f.TempFile.Write(b)
}

func (f *failingTemp) Commit(name string) error {
	if f.step == "commit" {
		return fs.ErrPermission
	}
	return f.TempFile.Commit(name)
}

func openDisk(t *testing.T, dir string) *localdisk.FS {
	t.Helper()
	disk, err := localdisk.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	return disk
}

func openEngine(t *testing.T, disk FS) (*Engine, *kms.Engine) {
	t.Helper()
	keys, err := kms.Open(t.Context(), disk, testRegion)
	if err != nil {
		t.Fatal(err)
	}
	e, err := Open(t.Context(), disk, testRegion, keys)
	if err != nil {
		t.Fatal(err)
	}
	return e, keys
}

func createSecret(t *testing.T, e *Engine, in CreateInput) VersionResult {
	t.Helper()
	result, err := e.Create(t.Context(), in)
	if err != nil {
		t.Fatalf("create %s: %v", in.Name, err)
	}
	return result
}

func putSecret(t *testing.T, e *Engine, in PutInput) VersionResult {
	t.Helper()
	result, err := e.Put(t.Context(), in)
	if err != nil {
		t.Fatalf("put %s: %v", in.SecretID, err)
	}
	return result
}

func getSecret(t *testing.T, e *Engine, in GetInput) ValueResult {
	t.Helper()
	result, err := e.Get(t.Context(), in)
	if err != nil {
		t.Fatalf("get %s: %v", in.SecretID, err)
	}
	return result
}

func requireCode(t *testing.T, err error, code string) {
	t.Helper()
	if got, ok := errors.AsType[*Error](err); !ok || got.Code != code {
		t.Fatalf("error = %v, want %s", err, code)
	}
}

func wantStages(t *testing.T, got VersionResult, want []string) {
	t.Helper()
	if !slices.Equal(got.VersionStages, want) {
		t.Errorf("version %s stages = %v, want %v", got.VersionID, got.VersionStages, want)
	}
}
