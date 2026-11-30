package eventsapi

import (
	"math"
	"net/http"
	"time"

	"github.com/yavosh/pail/internal/eventbridge"
)

type putEventEntry struct {
	EventBusName string
	Source       string
	DetailType   string
	Detail       string
	Resources    []string
	Time         *float64
}

type putEventsRequest struct {
	Entries    []putEventEntry
	EndpointID string `json:"EndpointId"`
}

type eventResult struct {
	EventID      string `json:"EventId,omitempty"`
	ErrorCode    string `json:",omitempty"`
	ErrorMessage string `json:",omitempty"`
}

type putEventsResponse struct {
	FailedEntryCount int
	Entries          []eventResult
}

const (
	firstJSONSecond = -62135596800
	lastJSONSecond  = 253402300799
)

func eventTime(epoch float64) time.Time {
	seconds, fraction := math.Modf(epoch)
	if seconds < firstJSONSecond || seconds > lastJSONSecond {
		// Preserve the invalid time so the engine can reject this entry.
		return time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC)
	}
	return time.Unix(int64(seconds), int64(fraction*float64(time.Second))).UTC()
}

func (h *handler) putEvents(r *http.Request, in putEventsRequest) (putEventsResponse, error) {
	if in.EndpointID != "" {
		return putEventsResponse{}, invalid("global event endpoints are not supported")
	}
	entries := make([]eventbridge.EventInput, len(in.Entries))
	for i, entry := range in.Entries {
		e := eventbridge.EventInput{
			Bus: entry.EventBusName, Source: entry.Source, DetailType: entry.DetailType,
			Detail: entry.Detail, Resources: entry.Resources,
		}
		if entry.Time != nil {
			e.Time = new(eventTime(*entry.Time))
		}
		entries[i] = e
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	results, err := h.events.PutEvents(r.Context(), entries, scheme+"://"+r.Host)
	if err != nil {
		return putEventsResponse{}, err
	}
	out := putEventsResponse{Entries: make([]eventResult, len(results))}
	for i, result := range results {
		out.Entries[i] = eventResult{EventID: result.EventID, ErrorCode: result.Code, ErrorMessage: result.Message}
		if result.Code != "" {
			out.FailedEntryCount++
		}
	}
	return out, nil
}

type testPatternRequest struct {
	Event        string
	EventPattern string
}

type testPatternResponse struct {
	Result bool
}

func testEventPattern(_ *http.Request, in testPatternRequest) (testPatternResponse, error) {
	result, err := eventbridge.TestEventPattern(in.Event, in.EventPattern)
	return testPatternResponse{Result: result}, err
}
