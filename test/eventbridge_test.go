package test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	eventtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	"github.com/yavosh/pail/internal/config"
)

const (
	eventSource = "com.pail.orders"
	eventKind   = "OrderCreated"
)

func (p *pail) eventsClient() *eventbridge.Client {
	return eventbridge.New(eventbridge.Options{
		BaseEndpoint: new(p.endpoint), Region: testRegion, HTTPClient: p.httpClient,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: testKey, SecretAccessKey: testSecret}, nil
		}),
		RetryMaxAttempts: 1,
	})
}

type eventEnvelope struct {
	Version, ID, Source, Account, Time, Region string
	DetailType                                 string `json:"detail-type"`
	Resources                                  []string
	Detail                                     json.RawMessage
}

func TestEventBridgeDelivery(t *testing.T) {
	p := startPail(t)
	ec, qc := p.eventsClient(), p.sqsClient()
	ctx := t.Context()
	const (
		ruleName = "deliver"
		pattern  = `{"source":["com.pail.orders"],"detail-type":["Ignored","OrderCreated"],"detail":{"order":{"status":["new"]}}}`
		detail   = `{"order":{"status":"new","quantity":2}}`
	)
	bus, err := ec.CreateEventBus(ctx, &eventbridge.CreateEventBusInput{Name: new("orders")})
	if err != nil {
		t.Fatalf("CreateEventBus(orders) error = %v", err)
	}
	directURL := mustQueue(t, qc, "direct-events")
	defaultURL := mustQueue(t, qc, "default-events")
	failingURL := mustQueue(t, qc, "deleted-events")
	subscribedURL, topicARN, _ := mustSubscribeQueue(t, p.snsClient(), qc, "topic-events", nil)
	directARN := eventQueueARN(t, qc, directURL)
	defaultARN := eventQueueARN(t, qc, defaultURL)
	failingARN := eventQueueARN(t, qc, failingURL)
	for _, ruleBus := range []*string{nil, bus.EventBusArn} {
		_, err := ec.PutRule(ctx, &eventbridge.PutRuleInput{
			EventBusName: ruleBus, Name: new(ruleName), EventPattern: new(pattern),
		})
		if err != nil {
			t.Fatalf("PutRule(%q, %q) error = %v", aws.ToString(ruleBus), ruleName, err)
		}
	}
	putEventTargets(t, ec, nil, ruleName, []eventtypes.Target{{Id: new("queue"), Arn: &defaultARN}})
	putEventTargets(t, ec, bus.EventBusArn, ruleName, []eventtypes.Target{
		{Id: new("a-deleted"), Arn: &failingARN}, {Id: new("b-queue"), Arn: &directARN}, {Id: new("c-topic"), Arn: &topicARN},
	})
	if _, err := qc.DeleteQueue(ctx, &sqs.DeleteQueueInput{QueueUrl: &failingURL}); err != nil {
		t.Fatalf("DeleteQueue(%q) error = %v", failingURL, err)
	}

	eventTime := time.Date(2026, time.June, 7, 8, 9, 10, 0, time.UTC)
	event := eventtypes.PutEventsRequestEntry{
		EventBusName: bus.EventBusArn, Source: new(eventSource), DetailType: new(eventKind), Detail: new(detail),
		Time: &eventTime, Resources: []string{directARN},
	}
	malformed := event
	malformed.Detail = new("{")
	unknownBus := event
	unknownBus.EventBusName = new("unknown")
	nonmatching := event
	nonmatching.Detail = new(`{"order":{"status":"NEW"}}`)
	out, err := ec.PutEvents(ctx, &eventbridge.PutEventsInput{
		Entries: []eventtypes.PutEventsRequestEntry{event, malformed, unknownBus, nonmatching},
	})
	if err != nil || out.FailedEntryCount != 1 || len(out.Entries) != 4 {
		t.Fatalf("PutEvents(mixed entries) = %v, %v, want four results with one failure", out, err)
	}
	for i, entry := range out.Entries {
		if i == 1 {
			if aws.ToString(entry.ErrorCode) != "MalformedDetail" || entry.EventId != nil {
				t.Errorf("entry %d = %+v, want MalformedDetail and no event ID", i, entry)
			}
			continue
		}
		if aws.ToString(entry.EventId) == "" || entry.ErrorCode != nil {
			t.Errorf("entry %d = %+v, want a successful event ID", i, entry)
		}
	}
	direct := takeEventMessage(t, qc, directURL)
	notified := takeEventMessage(t, qc, subscribedURL)
	var snsMessage snsEnvelope
	if err := json.Unmarshal([]byte(notified), &snsMessage); err != nil {
		t.Fatalf("SNS event message is not JSON: %v", err)
	}
	if snsMessage.Type != "Notification" || snsMessage.TopicArn != topicARN || snsMessage.Message != direct {
		t.Errorf("SNS message = %+v, want SNS notification containing the direct event", snsMessage)
	}
	verifyEnvelope(t, p, snsMessage)
	var env eventEnvelope
	if err := json.Unmarshal([]byte(direct), &env); err != nil {
		t.Fatalf("EventBridge message is not JSON: %v", err)
	}
	if env.Version != "0" || env.ID != aws.ToString(out.Entries[0].EventId) || env.Source != eventSource ||
		env.Account != "000000000000" || env.Region != testRegion || env.Time != eventTime.Format(time.RFC3339) ||
		env.DetailType != eventKind || !slices.Equal(env.Resources, event.Resources) {
		t.Errorf("event envelope = %+v, want ID %q and metadata from the matching entry", env, aws.ToString(out.Entries[0].EventId))
	}
	var gotDetail, wantDetail map[string]any
	if err := json.Unmarshal(env.Detail, &gotDetail); err != nil {
		t.Fatalf("event detail = %s, want JSON", env.Detail)
	}
	if err := json.Unmarshal([]byte(detail), &wantDetail); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotDetail, wantDetail) {
		t.Errorf("event detail = %s, want %s", env.Detail, detail)
	}
	for _, url := range []string{directURL, subscribedURL, defaultURL} {
		wantNoEventMessage(t, qc, url)
	}

	// Send the minimum timestamp directly because the SDK converts through UnixNano.
	const raw = `{"Entries":[{"Source":"` + eventSource + `","DetailType":"` + eventKind +
		`","Detail":"{\"order\":{\"status\":\"new\"}}","Time":-62135596800}]}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "AWSEvents.PutEvents")
	creds := aws.Credentials{AccessKeyID: testKey, SecretAccessKey: testSecret}
	hash := sha256.Sum256([]byte(raw))
	if err := v4.NewSigner().SignHTTP(ctx, creds, req, hex.EncodeToString(hash[:]), "events", testRegion, time.Now()); err != nil {
		t.Fatal(err)
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PutEvents with minimum time status = %d, want 200", resp.StatusCode)
	}
	body := takeEventMessage(t, qc, defaultURL)
	var defaultEvent eventEnvelope
	if err := json.Unmarshal([]byte(body), &defaultEvent); err != nil {
		t.Fatalf("default bus event is not JSON: %v", err)
	}
	if want := "0001-01-01T00:00:00Z"; defaultEvent.Time != want {
		t.Errorf("default bus event time = %q, want explicit time %q", defaultEvent.Time, want)
	}
	wantNoEventMessage(t, qc, directURL)
	wantNoEventMessage(t, qc, subscribedURL)

	event.EventBusName = bus.EventBusArn
	if _, err := ec.DisableRule(ctx, &eventbridge.DisableRuleInput{EventBusName: event.EventBusName, Name: new(ruleName)}); err != nil {
		t.Fatalf("DisableRule error = %v", err)
	}
	publishEvent(t, ec, event)
	wantNoEventMessage(t, qc, directURL)
	wantNoEventMessage(t, qc, subscribedURL)
	if _, err := ec.EnableRule(ctx, &eventbridge.EnableRuleInput{EventBusName: event.EventBusName, Name: new(ruleName)}); err != nil {
		t.Fatalf("EnableRule error = %v", err)
	}
	removed, err := ec.RemoveTargets(ctx, &eventbridge.RemoveTargetsInput{
		EventBusName: event.EventBusName, Rule: new(ruleName), Ids: []string{"c-topic"},
	})
	if err != nil || removed.FailedEntryCount != 0 {
		t.Fatalf("RemoveTargets(c-topic) = %v, %v, want success", removed, err)
	}
	publishEvent(t, ec, event)
	takeEventMessage(t, qc, directURL)
	wantNoEventMessage(t, qc, subscribedURL)
	wantNoEventMessage(t, qc, defaultURL)
}

func TestEventBridgePattern(t *testing.T) {
	c := startPail(t).eventsClient()
	const pattern = `{"source":["com.pail.orders"],"detail-type":["OrderCreated","OrderRestored"],"detail":{"active":[true],"status":["new","ready"],"quantity":[2.0],"note":[null]}}`
	const eventPrefix = `{"id":"example","account":"000000000000","time":"2026-06-07T08:09:10Z","region":"us-east-1","resources":[],"source":"com.pail.orders","detail-type":"OrderCreated","detail":`
	for _, tt := range []struct {
		name, detail string
		want         bool
	}{
		{"matches", `{"active":true,"status":"ready","quantity":2.0,"note":null,"extra":1}`, true},
		{"case differs", `{"active":true,"status":"Ready","quantity":2.0,"note":null}`, false},
		{"number differs", `{"active":true,"status":"ready","quantity":2,"note":null}`, false},
		{"boolean differs", `{"active":false,"status":"ready","quantity":2.0,"note":null}`, false},
		{"missing null", `{"active":true,"status":"ready","quantity":2.0}`, false},
		{"array intersection", `{"active":true,"status":["old","new"],"quantity":2.0,"note":null}`, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			accepted, err := c.TestEventPattern(t.Context(), &eventbridge.TestEventPatternInput{
				Event: new(eventPrefix + tt.detail + "}"), EventPattern: new(pattern),
			})
			if err != nil || accepted.Result != tt.want {
				t.Errorf("TestEventPattern(%s) = %v, %v, want %t", tt.detail, accepted, err, tt.want)
			}
		})
	}
	_, err := c.PutRule(t.Context(), &eventbridge.PutRuleInput{
		Name: new("unsupported-pattern"), EventPattern: new(`{"source":[{"prefix":"com."}]}`),
	})
	checkEventError(t, err, "InvalidEventPatternException")
}

func TestEventBridgeRestart(t *testing.T) {
	cfg := config.Config{
		Addr: "127.0.0.1:0", DataDir: t.TempDir(), Region: testRegion, Domain: "localhost",
		AccessKeyID: testKey, SecretAccessKey: testSecret,
	}
	const (
		busName     = "persistent-bus"
		ruleName    = "persistent-rule"
		description = "persistent event bus"
		queueName   = "persistent-target"
		targetID    = "queue"
	)
	var busARN, ruleARN, queueARN string
	if !t.Run("configure", func(t *testing.T) {
		p := startConfiguredPail(t, cfg)
		ec, qc := p.eventsClient(), p.sqsClient()
		bus, err := ec.CreateEventBus(t.Context(), &eventbridge.CreateEventBusInput{Name: new(busName), Description: new(description)})
		if err != nil {
			t.Fatalf("CreateEventBus(%q) error = %v", busName, err)
		}
		busARN = aws.ToString(bus.EventBusArn)
		rule, err := ec.PutRule(t.Context(), &eventbridge.PutRuleInput{
			EventBusName: &busARN, Name: new(ruleName), EventPattern: new(`{"source":["com.pail.orders"]}`),
			State: eventtypes.RuleStateDisabled,
		})
		if err != nil {
			t.Fatalf("PutRule(%q) error = %v", ruleName, err)
		}
		ruleARN = aws.ToString(rule.RuleArn)
		queueARN = eventQueueARN(t, qc, mustQueue(t, qc, queueName))
		putEventTargets(t, ec, &busARN, ruleName, []eventtypes.Target{{Id: new(targetID), Arn: &queueARN}})
	}) {
		return
	}
	p := startConfiguredPail(t, cfg)
	ec, qc := p.eventsClient(), p.sqsClient()
	ctx := t.Context()
	bus, err := ec.DescribeEventBus(ctx, &eventbridge.DescribeEventBusInput{Name: &busARN})
	if err != nil || aws.ToString(bus.Name) != busName || aws.ToString(bus.Arn) != busARN || aws.ToString(bus.Description) != description {
		t.Fatalf("DescribeEventBus after restart = %v, %v, want %s %q", bus, err, busARN, description)
	}
	rule, err := ec.DescribeRule(ctx, &eventbridge.DescribeRuleInput{EventBusName: new(busName), Name: new(ruleName)})
	if err != nil || rule.State != eventtypes.RuleStateDisabled || aws.ToString(rule.Arn) != ruleARN || aws.ToString(rule.EventBusName) != busName {
		t.Fatalf("DescribeRule after restart = %v, %v, want disabled rule %s on %s", rule, err, ruleARN, busName)
	}
	targets, err := ec.ListTargetsByRule(ctx, &eventbridge.ListTargetsByRuleInput{EventBusName: &busARN, Rule: new(ruleName)})
	if err != nil || len(targets.Targets) != 1 || aws.ToString(targets.Targets[0].Id) != targetID || aws.ToString(targets.Targets[0].Arn) != queueARN {
		t.Fatalf("ListTargetsByRule after restart = %v, %v, want [%s %s]", targets, err, targetID, queueARN)
	}
	queue, err := qc.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: new(queueName)})
	if err != nil {
		t.Fatalf("GetQueueUrl(%q) after restart error = %v", queueName, err)
	}
	event := eventtypes.PutEventsRequestEntry{EventBusName: &busARN, Source: new(eventSource), DetailType: new(eventKind), Detail: new("{}")}
	publishEvent(t, ec, event)
	wantNoEventMessage(t, qc, aws.ToString(queue.QueueUrl))
	if _, err := ec.EnableRule(ctx, &eventbridge.EnableRuleInput{EventBusName: &busARN, Name: new(ruleName)}); err != nil {
		t.Fatalf("EnableRule(%q) error = %v", ruleName, err)
	}
	publishEvent(t, ec, event)
	takeEventMessage(t, qc, aws.ToString(queue.QueueUrl))

	if _, err := ec.RemoveTargets(ctx, &eventbridge.RemoveTargetsInput{EventBusName: &busARN, Rule: new(ruleName), Ids: []string{targetID}}); err != nil {
		t.Fatalf("RemoveTargets(%q) error = %v", targetID, err)
	}
	if _, err := ec.DeleteRule(ctx, &eventbridge.DeleteRuleInput{EventBusName: &busARN, Name: new(ruleName)}); err != nil {
		t.Fatalf("DeleteRule(%q) error = %v", ruleName, err)
	}
	if _, err := ec.DeleteEventBus(ctx, &eventbridge.DeleteEventBusInput{Name: new(busName)}); err != nil {
		t.Fatalf("DeleteEventBus(%q) error = %v", busName, err)
	}
	_, err = ec.DescribeEventBus(ctx, &eventbridge.DescribeEventBusInput{Name: new(busName)})
	checkEventError(t, err, "ResourceNotFoundException")
}

func TestEventBridgeUnsupportedTargets(t *testing.T) {
	c := startPail(t).eventsClient()
	ctx := t.Context()
	const rule = "unsupported-targets"
	if _, err := c.PutRule(ctx, &eventbridge.PutRuleInput{Name: new(rule), EventPattern: new(`{"source":["com.pail.orders"]}`)}); err != nil {
		t.Fatalf("PutRule(%q) error = %v", rule, err)
	}
	out, err := c.PutTargets(ctx, &eventbridge.PutTargetsInput{Rule: new(rule), Targets: []eventtypes.Target{
		{Id: new("lambda"), Arn: new("arn:aws:lambda:us-east-1:000000000000:function:no")},
		{Id: new("fifo"), Arn: new("arn:aws:sqs:us-east-1:000000000000:events.fifo")},
	}})
	if err != nil || out.FailedEntryCount != 2 || len(out.FailedEntries) != 2 {
		t.Fatalf("PutTargets(unsupported ARNs) = %v, %v, want two failures", out, err)
	}
	for i, want := range []string{"lambda", "fifo"} {
		got := out.FailedEntries[i]
		if aws.ToString(got.TargetId) != want || aws.ToString(got.ErrorCode) == "" {
			t.Errorf("failed target %d = %+v, want error for %q", i, got, want)
		}
	}
}

func TestEventBridgeAuthentication(t *testing.T) {
	p := startPail(t)
	t.Run("unsigned", func(t *testing.T) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, p.endpoint, strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-amz-json-1.1")
		req.Header.Set("X-Amz-Target", "AWSEvents.DescribeEventBus")
		resp, err := p.httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if code := resp.Header.Get("X-Amzn-Errortype"); resp.StatusCode != http.StatusBadRequest || code != "MissingAuthenticationTokenException" {
			t.Errorf("unsigned DescribeEventBus = %d %q, want 400 MissingAuthenticationTokenException", resp.StatusCode, code)
		}
	})
	t.Run("unknown key", func(t *testing.T) {
		_, err := p.eventsClient().DescribeEventBus(t.Context(), &eventbridge.DescribeEventBusInput{}, func(o *eventbridge.Options) {
			o.Credentials = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
				return aws.Credentials{AccessKeyID: "invalid-test-key", SecretAccessKey: testSecret}, nil
			})
		})
		checkEventError(t, err, "UnrecognizedClientException")
	})
}

func eventQueueARN(t *testing.T, c *sqs.Client, url string) string {
	t.Helper()
	out, err := c.GetQueueAttributes(t.Context(), &sqs.GetQueueAttributesInput{
		QueueUrl: &url, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
	})
	if err != nil || out.Attributes["QueueArn"] == "" {
		t.Fatalf("GetQueueAttributes(%q) = %v, %v, want a queue ARN", url, out, err)
	}
	return out.Attributes["QueueArn"]
}

func putEventTargets(t *testing.T, c *eventbridge.Client, bus *string, rule string, targets []eventtypes.Target) {
	t.Helper()
	out, err := c.PutTargets(t.Context(), &eventbridge.PutTargetsInput{EventBusName: bus, Rule: &rule, Targets: targets})
	if err != nil || out.FailedEntryCount != 0 {
		t.Fatalf("PutTargets(%q, %q) = %v, %v, want zero failures", aws.ToString(bus), rule, out, err)
	}
}

func publishEvent(t *testing.T, c *eventbridge.Client, event eventtypes.PutEventsRequestEntry) {
	t.Helper()
	out, err := c.PutEvents(t.Context(), &eventbridge.PutEventsInput{Entries: []eventtypes.PutEventsRequestEntry{event}})
	if err != nil || out.FailedEntryCount != 0 || len(out.Entries) != 1 || aws.ToString(out.Entries[0].EventId) == "" {
		t.Fatalf("PutEvents on %q = %v, %v, want one successful event ID", aws.ToString(event.EventBusName), out, err)
	}
}

func takeEventMessage(t *testing.T, c *sqs.Client, url string) string {
	t.Helper()
	got := mustReceive(t, c, &sqs.ReceiveMessageInput{QueueUrl: &url})
	if _, err := c.DeleteMessage(t.Context(), &sqs.DeleteMessageInput{QueueUrl: &url, ReceiptHandle: got.ReceiptHandle}); err != nil {
		t.Fatalf("DeleteMessage(%q) error = %v", url, err)
	}
	return aws.ToString(got.Body)
}

func wantNoEventMessage(t *testing.T, c *sqs.Client, url string) {
	t.Helper()
	got, err := c.ReceiveMessage(t.Context(), &sqs.ReceiveMessageInput{QueueUrl: &url})
	if err != nil || len(got.Messages) != 0 {
		t.Fatalf("ReceiveMessage(%q) = %v, %v, want no messages", url, got, err)
	}
}

func checkEventError(t *testing.T, err error, code string) {
	t.Helper()
	api, ok := errors.AsType[smithy.APIError](err)
	if !ok || api.ErrorCode() != code {
		t.Fatalf("EventBridge error = %v, want %s", err, code)
	}
}
