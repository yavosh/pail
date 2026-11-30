package eventsapi

import (
	"encoding/json/jsontext"
	"net/http"

	"github.com/yavosh/pail/internal/eventbridge"
)

type targetRef struct {
	Rule         string
	EventBusName string
}

type target struct {
	ID  string `json:"Id"`
	ARN string `json:"Arn"`
}

type putTarget struct {
	target
	Other map[string]jsontext.Value `json:",unknown"`
}

type putTargetsRequest struct {
	targetRef
	Targets []putTarget
}

type removeTargetsRequest struct {
	targetRef
	IDs []string `json:"Ids"`
}

type targetFailure struct {
	TargetID     string `json:"TargetId"`
	ErrorCode    string
	ErrorMessage string
}

type changeTargetsResponse struct {
	FailedEntryCount int
	FailedEntries    []targetFailure
}

func (h *handler) putTargets(r *http.Request, in putTargetsRequest) (changeTargetsResponse, error) {
	targets := make([]eventbridge.Target, 0, len(in.Targets))
	for _, t := range in.Targets {
		if len(t.Other) != 0 {
			return changeTargetsResponse{}, invalid("target options are not supported")
		}
		targets = append(targets, eventbridge.Target{ID: t.ID, ARN: t.ARN})
	}
	failures, err := h.events.PutTargets(r.Context(), in.EventBusName, in.Rule, targets)
	return targetFailures(failures), err
}

func (h *handler) removeTargets(r *http.Request, in removeTargetsRequest) (changeTargetsResponse, error) {
	failures, err := h.events.RemoveTargets(r.Context(), in.EventBusName, in.Rule, in.IDs)
	return targetFailures(failures), err
}

func targetFailures(failures []eventbridge.TargetResult) changeTargetsResponse {
	out := changeTargetsResponse{FailedEntryCount: len(failures)}
	for _, f := range failures {
		out.FailedEntries = append(out.FailedEntries, targetFailure{TargetID: f.ID, ErrorCode: f.Code, ErrorMessage: f.Message})
	}
	return out
}

type listTargetsRequest struct {
	targetRef
	Limit     int
	NextToken string
}

type listTargetsResponse struct {
	Targets   []target
	NextToken string `json:",omitempty"`
}

func (h *handler) listTargets(r *http.Request, in listTargetsRequest) (listTargetsResponse, error) {
	targets, token, err := h.events.ListTargets(r.Context(), in.EventBusName, in.Rule, in.Limit, in.NextToken)
	out := listTargetsResponse{NextToken: token}
	for _, t := range targets {
		out.Targets = append(out.Targets, target{ID: t.ID, ARN: t.ARN})
	}
	return out, err
}
