package kmsapi

import (
	"net/http"

	"github.com/yavosh/pail/internal/kms"
)

type enableRotationInput struct {
	KeyID string `json:"KeyId"`
	Days  *int   `json:"RotationPeriodInDays"`
}

func (h *handler) enableRotation(r *http.Request, in enableRotationInput) (any, error) {
	days := 365
	if in.Days != nil {
		days = *in.Days
	}
	return nil, h.keys.EnableRotation(r.Context(), in.KeyID, days)
}

type rotationKeyInput struct {
	KeyID string `json:"KeyId"`
}

func (h *handler) disableRotation(r *http.Request, in rotationKeyInput) (any, error) {
	return nil, h.keys.DisableRotation(r.Context(), in.KeyID)
}

func (h *handler) getRotationStatus(r *http.Request, in rotationKeyInput) (any, error) {
	return h.keys.GetRotationStatus(r.Context(), in.KeyID)
}

func (h *handler) rotateKeyOnDemand(r *http.Request, in rotationKeyInput) (any, error) {
	id, err := h.keys.RotateKeyOnDemand(r.Context(), in.KeyID)
	return struct {
		KeyID string `json:"KeyId"`
	}{KeyID: id}, err
}

type listRotationsInput struct {
	pageInput
	IncludeKeyMaterial string `json:"IncludeKeyMaterial"`
}

func (h *handler) listRotations(r *http.Request, in listRotationsInput) (any, error) {
	rotations, marker, err := h.keys.ListRotations(r.Context(), in.KeyID, in.IncludeKeyMaterial, in.limit(100), in.Marker)
	return struct {
		Rotations []kms.Rotation `json:"Rotations"`
		pagination
	}{rotations, pagination{marker, marker != ""}}, err
}
