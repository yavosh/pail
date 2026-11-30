// Package secret stores versioned Secrets Manager values. See docs/storage.md.
package secret

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/yavosh/pail/internal/account"
	"github.com/yavosh/pail/internal/kms"
	"github.com/yavosh/pail/internal/tag"
	"github.com/yavosh/pail/internal/vfs"
)

const (
	secretsDir      = "secretsmanager/secrets"
	defaultKeyAlias = "alias/aws/secretsmanager"
)

var (
	namePattern   = regexp.MustCompile(`^[a-zA-Z0-9/_+=.@-]{1,512}$`)
	suffixPattern = regexp.MustCompile(`^[A-Za-z0-9]{6}$`)
)

// FS stores secret records with owner-only permissions.
type FS interface {
	vfs.FS
	CreatePrivateTemp() (vfs.TempFile, error)
}

// Keys is the KMS engine used to wrap and unwrap a version's envelope key.
type Keys interface {
	Describe(context.Context, string) (kms.Metadata, error)
	GenerateSecretsManagerDataKey(context.Context, kms.CryptoInput) (kms.CryptoResult, error)
	DecryptSecretsManagerDataKey(context.Context, kms.CryptoInput) (kms.CryptoResult, error)
}

// Engine serializes secret mutations and their atomic storage commits.
type Engine struct {
	mu      sync.Mutex
	fs      FS
	keys    Keys
	region  string
	records map[string]record
}

// Tag is a Secrets Manager resource tag.
type Tag = tag.Tag

type record struct {
	ARN             string             `json:"arn"`
	Name            string             `json:"name"`
	Description     string             `json:"description,omitempty"`
	KMSKeyID        string             `json:"kmsKeyId,omitempty"`
	CreatedDate     float64            `json:"createdDate"`
	LastChangedDate float64            `json:"lastChangedDate"`
	Tags            []Tag              `json:"tags,omitempty"`
	Versions        map[string]version `json:"versions"`
	Stages          map[string]string  `json:"stages"`
}

// CreateInput describes the secret's metadata and optional initial value.
type CreateInput struct {
	Name, Description, KMSKeyID string
	ClientRequestToken          *string
	SecretString                *string
	SecretBinary                []byte
	Tags                        []Tag
}

// Metadata describes a secret without exposing its value.
type Metadata struct {
	ARN, Name, Description, KMSKeyID string
	CreatedDate, LastChangedDate     float64
	Tags                             []Tag
	VersionIDsToStages               map[string][]string
}

// Error describes a service failure that the API can return to a client.
type Error struct {
	Code, Message string
}

func (e *Error) Error() string { return e.Message }

func fail(code, message string) error { return &Error{Code: code, Message: message} }

func invalid(message string) error { return fail("InvalidParameterException", message) }

func missingSecret() error { return fail("ResourceNotFoundException", "secret not found") }

// Open loads secret records without decrypting their contents.
func Open(ctx context.Context, fsys FS, region string, keys Keys) (*Engine, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := fsys.MkdirAll(secretsDir); err != nil {
		return nil, fmt.Errorf("create secrets directory: %w", err)
	}
	entries, err := fsys.ReadDir(secretsDir)
	if err != nil {
		return nil, fmt.Errorf("list secret records: %w", err)
	}
	e := &Engine{fs: fsys, keys: keys, region: region, records: map[string]record{}}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		file := path.Join(secretsDir, entry.Name())
		var r record
		if err := vfs.ReadJSON(fsys, file, &r); err != nil {
			return nil, fmt.Errorf("read secret record: %w", err)
		}
		if err := e.validateRecord(r, file); err != nil {
			return nil, err
		}
		e.records[r.Name] = r
	}
	return e, nil
}

func (e *Engine) validateRecord(r record, file string) error {
	suffix, match := strings.CutPrefix(r.ARN, e.arnPrefix()+r.Name+"-")
	if !namePattern.MatchString(r.Name) || !match || !suffixPattern.MatchString(suffix) ||
		file != secretFile(r.Name) || r.Versions == nil || r.Stages == nil {
		return errors.New("invalid secret record")
	}
	for id, v := range r.Versions {
		if !inLength(id, 32, 64) || len(v.WrappedKey) == 0 || len(v.Ciphertext) == 0 {
			return errors.New("secret record contains an invalid version")
		}
	}
	for stage, id := range r.Stages {
		if _, exists := r.Versions[id]; !exists || !inLength(stage, 1, 256) {
			return errors.New("secret record contains an invalid staging label")
		}
	}
	return nil
}

func (e *Engine) arnPrefix() string {
	return "arn:aws:secretsmanager:" + e.region + ":" + account.ID + ":secret:"
}

func secretFile(name string) string {
	sum := sha256.Sum256([]byte(name))
	return path.Join(secretsDir, hex.EncodeToString(sum[:])+".json")
}

func (e *Engine) find(id string) (record, error) {
	if !inLength(id, 1, 2048) {
		return record{}, invalid("secret id must contain 1 to 2048 characters")
	}
	if r, ok := e.records[id]; ok {
		return r, nil
	}
	if name, ok := strings.CutPrefix(id, e.arnPrefix()); ok && len(name) > 7 {
		if r, ok := e.records[name[:len(name)-7]]; ok && r.ARN == id {
			return r, nil
		}
	}
	return record{}, missingSecret()
}

func (e *Engine) commit(ctx context.Context, r record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("encode secret record: %w", err)
	}
	f, err := e.fs.CreatePrivateTemp()
	if err != nil {
		return fmt.Errorf("create secret record: %w", err)
	}
	defer func() { _ = f.Abort() }()
	if _, err := f.Write(b); err != nil {
		return fmt.Errorf("write secret record: %w", err)
	}
	if err := f.Commit(secretFile(r.Name)); err != nil {
		return fmt.Errorf("commit secret record: %w", err)
	}
	e.records[r.Name] = r
	return nil
}

// Create persists secret metadata and, when supplied, its first value.
func (e *Engine) Create(ctx context.Context, in CreateInput) (VersionResult, error) {
	if !namePattern.MatchString(in.Name) {
		return VersionResult{}, invalid("secret name must contain 1 to 512 supported ascii characters")
	}
	if !inLength(in.Description, 0, 2048) || !inLength(in.KMSKeyID, 0, 2048) {
		return VersionResult{}, invalid("description and kms key id must not exceed 2048 characters")
	}
	if err := validateTags(in.Tags); err != nil {
		return VersionResult{}, err
	}
	id, err := versionID(in.ClientRequestToken)
	if err != nil {
		return VersionResult{}, err
	}
	value, err := packValue(in.SecretString, in.SecretBinary)
	if err != nil {
		return VersionResult{}, err
	}
	defer clear(value)

	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return VersionResult{}, err
	}
	if r, exists := e.records[in.Name]; exists {
		if _, exists := r.Versions[id]; exists && value != nil {
			return e.retry(ctx, r, id, value)
		}
		return VersionResult{}, fail("ResourceExistsException", "secret already exists")
	}
	keyID, err := e.keyID(ctx, in.KMSKeyID)
	if err != nil {
		return VersionResult{}, err
	}
	now := timestamp()
	r := record{
		ARN: e.arnPrefix() + in.Name + "-" + rand.Text()[:6], Name: in.Name,
		Description: in.Description, KMSKeyID: keyID, Tags: slices.Clone(in.Tags),
		CreatedDate: now, LastChangedDate: now,
		Versions: map[string]version{}, Stages: map[string]string{},
	}
	if value == nil {
		if err := e.commit(ctx, r); err != nil {
			return VersionResult{}, err
		}
		return r.versionResult(""), nil
	}
	return e.addVersion(ctx, r, id, value, nil, now)
}

// Describe returns the secret's metadata and its labeled versions.
func (e *Engine) Describe(ctx context.Context, id string) (Metadata, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Metadata{}, err
	}
	r, err := e.find(id)
	if err != nil {
		return Metadata{}, err
	}
	versions := make(map[string][]string)
	for _, stage := range slices.Sorted(maps.Keys(r.Stages)) {
		id := r.Stages[stage]
		versions[id] = append(versions[id], stage)
	}
	return Metadata{
		ARN: r.ARN, Name: r.Name, Description: r.Description, KMSKeyID: r.KMSKeyID,
		CreatedDate: r.CreatedDate, LastChangedDate: r.LastChangedDate,
		Tags: slices.Clone(r.Tags), VersionIDsToStages: versions,
	}, nil
}

func validateTags(tags []Tag) error {
	if err := tag.Validate(tags, tag.MaxBucket); err != nil {
		return invalid("invalid secret tags")
	}
	unsupported := func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !unicode.IsSpace(r) &&
			!strings.ContainsRune("_./=+-@:", r)
	}
	for _, t := range tags {
		if strings.HasPrefix(strings.ToLower(t.Key), "aws:") ||
			strings.ContainsFunc(t.Key, unsupported) || strings.ContainsFunc(t.Value, unsupported) {
			return invalid("invalid secret tags")
		}
	}
	return nil
}

func inLength(value string, minLength, maxLength int) bool {
	n := utf8.RuneCountInString(value)
	return n >= minLength && n <= maxLength && utf8.ValidString(value)
}

func timestamp() float64 { return float64(time.Now().UnixMilli()) / 1000 }
