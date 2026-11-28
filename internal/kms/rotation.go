package kms

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"strconv"
)

const (
	minRotationDays   = 90
	maxRotationDays   = 2560
	maxOnDemand       = 25
	secondsPerDay     = 86400
	rotationConflict  = 20 * 60
	automaticRotation = "AUTOMATIC"
	onDemandRotation  = "ON_DEMAND"
)

type keyMaterial struct {
	Bytes []byte  `json:"bytes"`
	Date  float64 `json:"date,omitempty"`
	Type  string  `json:"type,omitempty"`
}

// RotationStatus describes a key's automatic rotation schedule.
type RotationStatus struct {
	KeyID        string  `json:"KeyId"`
	Enabled      bool    `json:"KeyRotationEnabled"`
	PeriodInDays int     `json:"RotationPeriodInDays,omitempty"`
	NextRotation float64 `json:"NextRotationDate,omitempty"`
}

// Rotation describes one generation of key material without exposing that material.
type Rotation struct {
	KeyID         string  `json:"KeyId"`
	KeyMaterialID string  `json:"KeyMaterialId"`
	State         string  `json:"KeyMaterialState"`
	Date          float64 `json:"RotationDate,omitempty"`
	Type          string  `json:"RotationType,omitempty"`
}

func (k *key) validRotation() bool {
	if k.Generations == nil {
		return len(k.Material) == 32 && k.RotationDays == 0 && k.NextRotation == 0
	}
	if k.Material != nil || len(k.Generations) == 0 {
		return false
	}
	if k.RotationDays == 0 {
		if k.NextRotation != 0 {
			return false
		}
	} else if !validRotationPeriod(k.RotationDays) || k.NextRotation <= 0 {
		return false
	}
	for i, material := range k.Generations {
		if len(material.Bytes) != 32 {
			return false
		}
		if i == 0 {
			if material.Date != 0 || material.Type != "" {
				return false
			}
			continue
		}
		if material.Date <= 0 || (material.Type != automaticRotation && material.Type != onDemandRotation) {
			return false
		}
	}
	return k.onDemandCount() <= maxOnDemand
}

func (k *key) currentGeneration() int {
	return max(0, len(k.Generations)-1)
}

func (k *key) generation(index int) keyMaterial {
	if k.Generations == nil {
		return keyMaterial{Bytes: k.Material}
	}
	return k.Generations[index]
}

func (k *key) migrateMaterial() {
	if k.Generations == nil {
		k.Generations = []keyMaterial{{Bytes: k.Material}}
		k.Material = nil
	}
}

func (k *key) rotate(now float64, rotationType string) {
	k.migrateMaterial()
	material := make([]byte, 32)
	_, _ = rand.Read(material)
	k.Generations = append(slices.Clone(k.Generations), keyMaterial{Bytes: material, Date: now, Type: rotationType})
}

func (k *key) rotateIfDue(now float64) bool {
	if k.State != "Enabled" || k.NextRotation == 0 || now < k.NextRotation {
		return false
	}
	k.rotate(now, automaticRotation)
	k.NextRotation = now + float64(k.RotationDays)*secondsPerDay
	return true
}

func (k *key) onDemandCount() int {
	count := 0
	for _, material := range k.Generations {
		if material.Type == onDemandRotation {
			count++
		}
	}
	return count
}

func validRotationPeriod(days int) bool {
	return days >= minRotationDays && days <= maxRotationDays
}

// EnableRotation starts a new automatic rotation schedule when the period changes.
func (e *Engine) EnableRotation(ctx context.Context, id string, days int) error {
	if !validRotationPeriod(days) {
		return invalid("rotation period must be between 90 and 2560 days")
	}
	return e.setRotation(ctx, id, days)
}

// DisableRotation clears the automatic rotation schedule.
func (e *Engine) DisableRotation(ctx context.Context, id string) error {
	return e.setRotation(ctx, id, 0)
}

func (e *Engine) setRotation(ctx context.Context, id string, days int) error {
	if err := e.lock(ctx); err != nil {
		return err
	}
	defer e.mu.Unlock()
	k, err := e.resolve(id, false)
	if err != nil {
		return err
	}
	if err := active(k); err != nil {
		return err
	}
	if k.RotationDays == days {
		return nil
	}
	k.migrateMaterial()
	k.RotationDays, k.NextRotation = days, 0
	if days != 0 {
		k.NextRotation = timestamp() + float64(days)*secondsPerDay
	}
	next := e.snapshot()
	next.Keys[k.ID] = k
	return e.commit(next)
}

// GetRotationStatus reports the schedule unless deletion is pending.
func (e *Engine) GetRotationStatus(ctx context.Context, id string) (RotationStatus, error) {
	if err := e.lock(ctx); err != nil {
		return RotationStatus{}, err
	}
	defer e.mu.Unlock()
	k, err := e.resolve(id, false)
	if err != nil {
		return RotationStatus{}, err
	}
	status := RotationStatus{KeyID: k.ID}
	if k.State != "PendingDeletion" && k.RotationDays != 0 {
		status.Enabled, status.PeriodInDays, status.NextRotation = true, k.RotationDays, k.NextRotation
	}
	return status, nil
}

// RotateKeyOnDemand persists new material without changing the automatic schedule.
func (e *Engine) RotateKeyOnDemand(ctx context.Context, id string) (string, error) {
	if err := e.lock(ctx); err != nil {
		return "", err
	}
	defer e.mu.Unlock()
	k, err := e.resolve(id, false)
	if err != nil {
		return "", err
	}
	if err := active(k); err != nil {
		return "", err
	}
	now := timestamp()
	if k.NextRotation != 0 && k.NextRotation-now <= rotationConflict {
		return "", fail("ConflictException", "automatic rotation is scheduled within 20 minutes")
	}
	if k.onDemandCount() >= maxOnDemand {
		return "", fail("LimitExceededException", "key has reached the on-demand rotation limit")
	}
	k.rotate(now, onDemandRotation)
	next := e.snapshot()
	next.Keys[k.ID] = k
	if err := e.commit(next); err != nil {
		return "", err
	}
	return k.ID, nil
}

// ListRotations returns material generations in creation order.
func (e *Engine) ListRotations(ctx context.Context, id, include string, limit int, marker string) ([]Rotation, string, error) {
	start := 1
	switch include {
	case "", "ROTATIONS_ONLY":
		include = "ROTATIONS_ONLY"
	case "ALL_KEY_MATERIAL":
		start = 0
	default:
		return nil, "", invalid("invalid key material filter")
	}
	if err := e.lock(ctx); err != nil {
		return nil, "", err
	}
	defer e.mu.Unlock()
	k, err := e.resolve(id, false)
	if err != nil {
		return nil, "", err
	}
	current := k.currentGeneration()
	names := make([]string, 0, current+1-start)
	for i := start; i <= current; i++ {
		names = append(names, fmt.Sprintf("%016x", i))
	}
	names, next, err := page(names, limit, marker, "rotations:"+k.ID+":"+include)
	if err != nil {
		return nil, "", err
	}
	rotations := make([]Rotation, 0, len(names))
	for _, name := range names {
		i, _ := strconv.ParseUint(name, 16, 64)
		m := k.generation(int(i))
		state := "NON_CURRENT"
		if int(i) == current {
			state = "CURRENT"
		}
		rotations = append(rotations, Rotation{
			KeyID: k.ID, KeyMaterialID: materialID(m.Bytes), State: state, Date: m.Date, Type: m.Type,
		})
	}
	return rotations, next, nil
}
