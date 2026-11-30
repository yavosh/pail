package diff

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

const (
	eventRuleName     = "orders"
	eventBusDetails   = "pail differential test bus"
	eventOrderPattern = `{"source":["com.pail.orders"],"detail-type":["OrderCreated"],"detail":{"order":{"state":["new"]}}}`
)

func eventsStep(name, operation, body string) step {
	return step{name: name, method: http.MethodPost, service: "events", target: "AWSEvents." + operation, body: body}
}

func eventBridgeRulesScenario() scenario {
	pattern, _ := json.Marshal(eventOrderPattern)
	eventForPattern := func(state string) string {
		event, _ := json.Marshal(`{"id":"a1a70b44-4b37-47ff-9c72-46291b9c3997","account":"000000000000",` +
			`"source":"com.pail.orders","time":"2026-06-07T08:09:10Z","region":"us-east-1","resources":[],` +
			`"detail-type":"OrderCreated","detail":{"order":{"state":"` + state + `"}}}`)
		return `{"Event":` + string(event) + `,"EventPattern":` + string(pattern) + `}`
	}
	const rule = `{"Name":"` + eventRuleName + `","EventBusName":"{eventBusArn}"}`
	const event = `{"EventBusName":"{eventBusArn}","Source":"com.pail.orders","DetailType":"OrderCreated","Detail":"{\"order\":{\"state\":\"new\"}}"}`
	const invalid = `{"EventBusName":"{eventBusArn}","Source":"com.pail.orders","DetailType":"OrderCreated","Detail":"{"}`
	const unknownBus = `{"EventBusName":"{name}-absent","Source":"com.pail.orders","DetailType":"OrderCreated","Detail":"{}"}`
	return scenario{name: "eventbridge-rules", check: checkEventBridgeRules, steps: []step{
		eventsStep("create-bus", "CreateEventBus", `{"Name":"{name}","Description":"`+eventBusDetails+`"}`),
		eventsStep("describe-bus", "DescribeEventBus", `{"Name":"{eventBusArn}"}`),
		eventsStep("put-rule", "PutRule", `{"Name":"`+eventRuleName+`","EventBusName":"{name}","EventPattern":`+string(pattern)+`}`),
		eventsStep("describe-enabled", "DescribeRule", rule),
		eventsStep("disable-rule", "DisableRule", rule),
		eventsStep("describe-disabled", "DescribeRule", rule),
		eventsStep("enable-rule", "EnableRule", rule),
		eventsStep("match-pattern", "TestEventPattern", eventForPattern("new")),
		eventsStep("miss-pattern", "TestEventPattern", eventForPattern("NEW")),
		eventsStep("publish", "PutEvents", `{"Entries":[`+event+","+invalid+","+unknownBus+`]}`),
		eventsStep("delete-rule", "DeleteRule", rule),
		eventsStep("delete-bus", "DeleteEventBus", `{"Name":"{name}"}`),
	}}
}

type eventBridgeResponse struct {
	ARN, Name, EventBusARN, RuleARN, Description string
	EventBusName, EventPattern, State            string
	Result                                       *bool
	FailedEntryCount                             int
	Entries                                      []struct{ EventID, ErrorCode string }
}

func checkEventBridgeRules(steps []step, responses []response) error {
	byStep := make(map[string]eventBridgeResponse, len(steps))
	for i, st := range steps {
		r := responses[i]
		if r.status != http.StatusOK {
			return fmt.Errorf("%s status = %d, want 200", st.name, r.status)
		}
		switch st.name {
		case "disable-rule", "enable-rule", "delete-rule", "delete-bus":
			continue
		}
		var out eventBridgeResponse
		if json.Unmarshal(r.body, &out) != nil {
			return fmt.Errorf("%s response is not a json object", st.name)
		}
		byStep[st.name] = out
	}
	bus := byStep["describe-bus"]
	if !strings.HasPrefix(bus.Name, "pail-diff-") || !isEventBridgeARN(bus.ARN, "event-bus/"+bus.Name) ||
		bus.ARN != byStep["create-bus"].EventBusARN || bus.Description != eventBusDetails {
		return errors.New("describe did not return the created event bus")
	}
	ruleARN := strings.Replace(bus.ARN, ":event-bus/", ":rule/", 1) + "/" + eventRuleName
	if byStep["put-rule"].RuleARN != ruleARN {
		return errors.New("put-rule returned a rule arn outside the created event bus")
	}
	for _, want := range []struct{ step, state string }{{"describe-enabled", "ENABLED"}, {"describe-disabled", "DISABLED"}} {
		got := byStep[want.step]
		if got.ARN != ruleARN || got.Name != eventRuleName || got.EventBusName != bus.Name ||
			got.EventPattern != eventOrderPattern || got.State != want.state {
			return fmt.Errorf("%s did not describe the created %s rule", want.step, want.state)
		}
	}
	for _, want := range []struct {
		step   string
		result bool
	}{{"match-pattern", true}, {"miss-pattern", false}} {
		result := byStep[want.step].Result
		if result == nil || *result != want.result {
			return fmt.Errorf("%s did not return %t", want.step, want.result)
		}
	}
	published := byStep["publish"]
	if published.FailedEntryCount != 1 || len(published.Entries) != 3 {
		return errors.New("publish did not return one failure in three results")
	}
	for i, entry := range published.Entries {
		if i == 1 {
			if entry.ErrorCode != "MalformedDetail" || entry.EventID != "" {
				return errors.New("publish did not reject the malformed second entry")
			}
			continue
		}
		if !uuidPattern.MatchString(entry.EventID) || entry.ErrorCode != "" {
			return fmt.Errorf("publish entry %d did not return a successful event id", i)
		}
	}
	if published.Entries[0].EventID == published.Entries[2].EventID {
		return errors.New("publish entries reused the same event id")
	}
	return nil
}

func isEventBridgeARN(arn, resource string) bool {
	rest, ok := strings.CutPrefix(arn, "arn:aws:events:"+region+":")
	account, actual, _ := strings.Cut(rest, ":")
	return ok && actual == resource && len(account) == 12 && accountPattern.MatchString(account)
}

func captureEventBridgeResources(vars map[string]string, operation string, body []byte) {
	name := vars["name"]
	if !strings.HasPrefix(name, "pail-diff-") {
		return
	}
	var out eventBridgeResponse
	switch operation {
	case "AWSEvents.CreateEventBus":
		if json.Unmarshal(body, &out) == nil && isEventBridgeARN(out.EventBusARN, "event-bus/"+name) {
			vars["eventBusArn"] = out.EventBusARN
		}
	case "AWSEvents.PutRule":
		arn := strings.Replace(vars["eventBusArn"], ":event-bus/", ":rule/", 1) + "/" + eventRuleName
		if json.Unmarshal(body, &out) == nil && out.RuleARN == arn {
			vars["eventRuleArn"] = out.RuleARN
		}
	case "AWSEvents.DeleteRule":
		delete(vars, "eventRuleArn")
	case "AWSEvents.DeleteEventBus":
		delete(vars, "eventBusArn")
	}
}

func cleanupEventBridgeResources(t *testing.T, tg *target, vars map[string]string) {
	t.Helper()
	bus, arn := vars["name"], vars["eventBusArn"]
	if !strings.HasPrefix(bus, "pail-diff-") || !isEventBridgeARN(arn, "event-bus/"+bus) {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Minute)
	defer cancel()
	if vars["eventRuleArn"] != "" {
		body, _ := json.Marshal(map[string]string{"EventBusName": arn, "Name": eventRuleName})
		r, err := tg.do(ctx, eventsStep("cleanup-rule", "DeleteRule", string(body)), "")
		if err != nil || r.status != http.StatusOK {
			t.Errorf("delete eventbridge test rule: %s", failure(r, err))
		}
	}
	body, _ := json.Marshal(map[string]string{"Name": bus})
	r, err := tg.do(ctx, eventsStep("cleanup-bus", "DeleteEventBus", string(body)), "")
	if err != nil || r.status != http.StatusOK {
		t.Errorf("delete eventbridge test bus: %s", failure(r, err))
	}
}

func maskEventBridgeResponse(body []byte) []byte {
	var object map[string]json.RawMessage
	if json.Unmarshal(body, &object) != nil {
		return body
	}
	for _, field := range []string{"CreationTime", "LastModifiedTime"} {
		if _, ok := object[field]; ok {
			object[field] = json.RawMessage(`"<volatile>"`)
		}
	}
	var entries []map[string]json.RawMessage
	if json.Unmarshal(object["Entries"], &entries) == nil {
		for _, entry := range entries {
			if _, ok := entry["ErrorMessage"]; ok {
				entry["ErrorMessage"] = json.RawMessage(`"<present>"`)
			}
		}
		object["Entries"], _ = json.Marshal(entries)
	}
	out, _ := json.Marshal(object)
	return out
}
