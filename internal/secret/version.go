package secret

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"maps"
	"slices"
)

const (
	currentStage  = "AWSCURRENT"
	previousStage = "AWSPREVIOUS"
	maxStages     = 20
	maxVersions   = 100
	versionMinAge = 24 * 60 * 60
)

type version struct {
	CreatedDate float64 `json:"createdDate"`
	WrappedKey  []byte  `json:"wrappedKey"`
	Ciphertext  []byte  `json:"ciphertext"`
}

// VersionResult identifies a secret and one of its versions.
type VersionResult struct {
	ARN, Name, VersionID string
	VersionStages        []string
}

// PutInput describes a new version of an existing secret.
type PutInput struct {
	SecretID           string
	ClientRequestToken *string
	SecretString       *string
	SecretBinary       []byte
	VersionStages      []string
}

// GetInput selects a secret version by ID, label, or both.
type GetInput struct {
	SecretID                string
	VersionID, VersionStage *string
}

// ValueResult contains one decrypted version of a secret.
type ValueResult struct {
	VersionResult
	CreatedDate  float64
	SecretString *string
	SecretBinary []byte
}

// Put adds a version and moves the requested labels in one commit.
func (e *Engine) Put(ctx context.Context, in PutInput) (VersionResult, error) {
	id, err := versionID(in.ClientRequestToken)
	if err != nil {
		return VersionResult{}, err
	}
	if err := validateStages(in.VersionStages); err != nil {
		return VersionResult{}, err
	}
	value, err := packValue(in.SecretString, in.SecretBinary)
	if err != nil {
		return VersionResult{}, err
	}
	if value == nil {
		return VersionResult{}, invalid("a secret value is required")
	}
	defer clear(value)

	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return VersionResult{}, err
	}
	r, err := e.find(in.SecretID)
	if err != nil {
		return VersionResult{}, err
	}
	if _, exists := r.Versions[id]; exists {
		return e.retry(ctx, r, id, value)
	}
	return e.addVersion(ctx, r, id, value, in.VersionStages, timestamp())
}

// Get resolves the requested version and decrypts its value.
func (e *Engine) Get(ctx context.Context, in GetInput) (ValueResult, error) {
	if in.VersionID != nil && !inLength(*in.VersionID, 32, 64) {
		return ValueResult{}, invalid("version id must contain 32 to 64 characters")
	}
	if in.VersionStage != nil && !inLength(*in.VersionStage, 1, 256) {
		return ValueResult{}, invalid("version stage must contain 1 to 256 characters")
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return ValueResult{}, err
	}
	r, err := e.find(in.SecretID)
	if err != nil {
		return ValueResult{}, err
	}
	id := r.Stages[currentStage]
	switch {
	case in.VersionID != nil:
		id = *in.VersionID
		if in.VersionStage != nil && r.Stages[*in.VersionStage] != id {
			return ValueResult{}, fail("InvalidRequestException", "version id and version stage refer to different versions")
		}
	case in.VersionStage != nil:
		id = r.Stages[*in.VersionStage]
	}
	v, ok := r.Versions[id]
	if !ok {
		return ValueResult{}, fail("ResourceNotFoundException", "secret version not found")
	}
	plaintext, err := e.decrypt(ctx, r, id)
	if err != nil {
		return ValueResult{}, err
	}
	result := ValueResult{VersionResult: r.versionResult(id), CreatedDate: v.CreatedDate}
	if plaintext[0] == stringValue {
		result.SecretString = new(string(plaintext[1:]))
		clear(plaintext)
	} else {
		result.SecretBinary = plaintext[1:]
	}
	return result, nil
}

func (e *Engine) retry(ctx context.Context, r record, id string, value []byte) (VersionResult, error) {
	plaintext, err := e.decrypt(ctx, r, id)
	if err != nil {
		return VersionResult{}, err
	}
	defer clear(plaintext)
	if !bytes.Equal(plaintext, value) {
		return VersionResult{}, fail("ResourceExistsException", "a version with this request token already exists")
	}
	return r.versionResult(id), nil
}

func (e *Engine) addVersion(ctx context.Context, r record, id string, value []byte, stages []string, now float64) (VersionResult, error) {
	r.Stages = maps.Clone(r.Stages)
	oldCurrent := r.Stages[currentStage]
	for _, stage := range stages {
		r.Stages[stage] = id
	}
	if stages == nil || len(r.Versions) == 0 {
		r.Stages[currentStage] = id
	}
	if oldCurrent != "" && r.Stages[currentStage] == id {
		r.Stages[previousStage] = oldCurrent
	}
	if len(r.Stages) > maxStages {
		return VersionResult{}, fail("LimitExceededException", "secret has too many staging labels")
	}
	r.Versions = maps.Clone(r.Versions)
	if len(r.Versions) >= maxVersions && !r.pruneVersion(now) {
		return VersionResult{}, fail("LimitExceededException", "secret has too many versions")
	}
	v, err := e.encrypt(ctx, r, id, value, now)
	if err != nil {
		return VersionResult{}, err
	}
	r.Versions[id] = v
	r.LastChangedDate = now
	if err := e.commit(ctx, r); err != nil {
		return VersionResult{}, err
	}
	return r.versionResult(id), nil
}

// pruneVersion removes an old unlabeled version only when room is needed.
func (r *record) pruneVersion(now float64) bool {
	labeled := make(map[string]bool, len(r.Stages))
	for _, id := range r.Stages {
		labeled[id] = true
	}
	oldestID := ""
	oldestDate := now - versionMinAge
	for id, v := range r.Versions {
		if !labeled[id] && (v.CreatedDate < oldestDate ||
			(v.CreatedDate == oldestDate && (oldestID == "" || id < oldestID))) {
			oldestID, oldestDate = id, v.CreatedDate
		}
	}
	delete(r.Versions, oldestID)
	return oldestID != ""
}

func versionID(token *string) (string, error) {
	if token == nil {
		var raw [16]byte
		_, _ = rand.Read(raw[:])
		return hex.EncodeToString(raw[:]), nil
	}
	if !inLength(*token, 32, 64) {
		return "", invalid("client request token must contain 32 to 64 characters")
	}
	return *token, nil
}

func validateStages(stages []string) error {
	if stages == nil {
		return nil
	}
	if len(stages) == 0 || len(stages) > maxStages {
		return invalid("version stages must contain 1 to 20 labels")
	}
	seen := make(map[string]bool, len(stages))
	for _, stage := range stages {
		if !inLength(stage, 1, 256) || seen[stage] {
			return invalid("version stages must be unique and contain 1 to 256 characters")
		}
		seen[stage] = true
	}
	return nil
}

func (r *record) versionResult(id string) VersionResult {
	result := VersionResult{ARN: r.ARN, Name: r.Name, VersionID: id}
	for _, stage := range slices.Sorted(maps.Keys(r.Stages)) {
		if r.Stages[stage] == id {
			result.VersionStages = append(result.VersionStages, stage)
		}
	}
	return result
}
