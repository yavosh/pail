package eventsapi

import (
	"net/http"

	"github.com/yavosh/pail/internal/account"
	"github.com/yavosh/pail/internal/eventbridge"
)

type empty struct{}

type busRef struct {
	Name string
}

type createBusRequest struct {
	Name             string
	Description      string
	EventSourceName  string
	KMSKeyIdentifier string `json:"KmsKeyIdentifier"`
	DeadLetterConfig *empty
	LogConfig        *empty
	Tags             []empty
}

type createBusResponse struct {
	EventBusARN string `json:"EventBusArn"`
	Description string `json:",omitempty"`
}

func (h *handler) createBus(r *http.Request, in createBusRequest) (createBusResponse, error) {
	if in.EventSourceName != "" || in.KMSKeyIdentifier != "" || in.DeadLetterConfig != nil || in.LogConfig != nil || len(in.Tags) != 0 {
		return createBusResponse{}, invalid("event bus options are not supported")
	}
	bus, err := h.events.CreateBus(r.Context(), in.Name, in.Description)
	return createBusResponse{EventBusARN: bus.ARN, Description: bus.Description}, err
}

type describeBusResponse struct {
	Name             string
	ARN              string  `json:"Arn"`
	Description      string  `json:",omitempty"`
	CreationTime     float64 `json:",omitempty"`
	LastModifiedTime float64 `json:",omitempty"`
}

func (h *handler) describeBus(r *http.Request, in busRef) (describeBusResponse, error) {
	bus, err := h.events.DescribeBus(r.Context(), in.Name)
	return describeBusResponse{
		Name: bus.Name, ARN: bus.ARN, Description: bus.Description,
		CreationTime: bus.CreationTime, LastModifiedTime: bus.LastModifiedTime,
	}, err
}

func (h *handler) deleteBus(r *http.Request, in busRef) (empty, error) {
	return empty{}, h.events.DeleteBus(r.Context(), in.Name)
}

type ruleRef struct {
	Name         string
	EventBusName string
}

type putRuleRequest struct {
	ruleRef
	Description        string
	EventPattern       string
	State              string
	ScheduleExpression string
	RoleARN            string `json:"RoleArn"`
	Tags               []empty
}

type putRuleResponse struct {
	RuleARN string `json:"RuleArn"`
}

func (h *handler) putRule(r *http.Request, in putRuleRequest) (putRuleResponse, error) {
	if in.ScheduleExpression != "" || in.RoleARN != "" || len(in.Tags) != 0 {
		return putRuleResponse{}, invalid("rule schedules, roles, and tags are not supported")
	}
	rule, err := h.events.PutRule(r.Context(), eventbridge.RuleInput{
		Bus: in.EventBusName, Name: in.Name, Pattern: in.EventPattern, Description: in.Description, State: in.State,
	})
	return putRuleResponse{RuleARN: rule.ARN}, err
}

type describeRuleResponse struct {
	Name         string
	ARN          string `json:"Arn"`
	EventBusName string
	EventPattern string
	CreatedBy    string
	Description  string `json:",omitempty"`
	State        string
}

func (h *handler) describeRule(r *http.Request, in ruleRef) (describeRuleResponse, error) {
	rule, err := h.events.DescribeRule(r.Context(), in.EventBusName, in.Name)
	return describeRuleResponse{
		Name: rule.Name, ARN: rule.ARN, EventBusName: rule.Bus,
		EventPattern: rule.Pattern, CreatedBy: account.ID, Description: rule.Description, State: rule.State,
	}, err
}

func (h *handler) setRule(enabled bool) func(*http.Request, ruleRef) (empty, error) {
	return func(r *http.Request, in ruleRef) (empty, error) {
		return empty{}, h.events.SetRuleEnabled(r.Context(), in.EventBusName, in.Name, enabled)
	}
}

func (h *handler) deleteRule(r *http.Request, in ruleRef) (empty, error) {
	return empty{}, h.events.DeleteRule(r.Context(), in.EventBusName, in.Name)
}

func invalid(message string) error {
	return &eventbridge.Error{Code: "ValidationException", Message: message}
}
