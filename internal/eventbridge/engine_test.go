package eventbridge

import (
	"context"
	"errors"
	"io/fs"
	"slices"
	"testing"
	"time"

	"github.com/yavosh/pail/internal/account"
	"github.com/yavosh/pail/internal/vfs"
	"github.com/yavosh/pail/internal/vfs/localdisk"
)

const (
	testRegion = "us-east-1"
	queueARN   = "arn:aws:sqs:" + testRegion + ":" + account.ID + ":queue"
	topicARN   = "arn:aws:sns:" + testRegion + ":" + account.ID + ":topic"
)

type testDelivery struct {
	send func(ctx context.Context, arn, body, baseURL string) error
}

func (d testDelivery) Supports(arn string) bool { return arn == queueARN || arn == topicARN }

func (d testDelivery) Deliver(ctx context.Context, arn, body, baseURL string) error {
	return d.send(ctx, arn, body, baseURL)
}

func testFS(t *testing.T) vfs.FS {
	t.Helper()
	disk, err := localdisk.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	return disk
}

func openEngine(t *testing.T, fsys vfs.FS, delivery Delivery) *Engine {
	t.Helper()
	e, err := Open(t.Context(), fsys, testRegion, delivery)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func createRule(t *testing.T, e *Engine, bus, name, pattern string) {
	t.Helper()
	if _, err := e.PutRule(t.Context(), RuleInput{Bus: bus, Name: name, Pattern: pattern}); err != nil {
		t.Fatal(err)
	}
}

func requireCode(t *testing.T, err error, want string) {
	t.Helper()
	if service, ok := errors.AsType[*Error](err); !ok || service.Code != want {
		t.Fatalf("error = %v, want %s", err, want)
	}
}

func TestPublishSnapshotAndEntryResults(t *testing.T) {
	ctx := t.Context()
	var e *Engine
	var received []string
	var eventIDs []string
	d := testDelivery{send: func(ctx context.Context, arn, body, _ string) error {
		received = append(received, arn)
		event, err := decodeObject(body)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := event["id"].(string)
		eventIDs = append(eventIDs, id)
		if event["version"] != "0" || event["account"] != account.ID || event["region"] != testRegion ||
			event["time"] != "2020-01-02T03:04:05Z" || event["source"] != "shop" || event["detail-type"] != "Order" {
			t.Errorf("delivered unexpected event metadata: %s", body)
		}
		if matches, err := TestEventPattern(body, `{"detail":{"count":[9223372036854775807]}}`); err != nil || !matches {
			t.Errorf("test delivered pattern = %v, %v, want true", matches, err)
		}
		if arn == queueARN {
			if !e.mu.TryLock() {
				t.Fatal("target delivery holds the engine mutex")
			}
			e.mu.Unlock()
			if _, err := e.RemoveTargets(ctx, "shop", "orders", []string{"two"}); err != nil {
				t.Fatal(err)
			}
			return errors.New("test delivery failed")
		}
		return nil
	}}
	e = openEngine(t, testFS(t), d)
	bus, err := e.CreateBus(ctx, "shop", "")
	if err != nil {
		t.Fatal(err)
	}
	createRule(t, e, bus.ARN, "orders", `{"source":["shop"],"detail":{"count":[9223372036854775807]}}`)
	if failed, err := e.PutTargets(ctx, "shop", "orders", []Target{{"one", queueARN}, {"two", topicARN}}); err != nil || len(failed) > 0 {
		t.Fatalf("PutTargets = %v, %v, want successful entries", failed, err)
	}
	createRule(t, e, "", "orders", `{"source":["shop"]}`)
	if failed, err := e.PutTargets(ctx, "", "orders", []Target{{"default", queueARN}}); err != nil || len(failed) > 0 {
		t.Fatalf("PutTargets on default = %v, %v, want successful entry", failed, err)
	}
	valid := EventInput{
		Bus: bus.ARN, Source: "shop", DetailType: "Order", Detail: `{"count":9223372036854775807}`,
		Time: new(time.Date(2020, time.January, 2, 3, 4, 5, 0, time.UTC)),
	}
	malformed, unknown, invalidTime, nonmatch := valid, valid, valid, valid
	malformed.Detail = `[]`
	unknown.Bus = "absent"
	invalidTime.Time = new(time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC))
	nonmatch.Detail = `{"count":9223372036854775806}`
	results, err := e.PutEvents(ctx, []EventInput{valid, malformed, unknown, {}, invalidTime, nonmatch}, "")
	if err != nil || len(results) != 6 {
		t.Fatalf("PutEvents = %v, %v, want six results", results, err)
	}
	for i, want := range []string{"", "MalformedDetail", "", "InvalidArgument", "InvalidArgument", ""} {
		if got := results[i]; got.Code != want || (got.EventID != "") != (want == "") {
			t.Errorf("result %d = %+v, want code %q and only success IDs", i, got, want)
		}
	}
	if !slices.Equal(received, []string{queueARN, topicARN}) ||
		!slices.Equal(eventIDs, []string{results[0].EventID, results[0].EventID}) {
		t.Errorf("deliveries = %v with IDs %v, want both targets with %s", received, eventIDs, results[0].EventID)
	}
}

func TestPersistedConfiguration(t *testing.T) {
	ctx := t.Context()
	fsys := &failingFS{FS: testFS(t)}
	d := testDelivery{}
	e := openEngine(t, fsys, d)
	bus, err := e.CreateBus(ctx, "shop", "store events")
	if err != nil {
		t.Fatal(err)
	}
	createRule(t, e, bus.ARN, "orders", `{"source":["shop"]}`)
	failed, err := e.PutTargets(ctx, bus.ARN, "orders", []Target{
		{"b", queueARN}, {"a", topicARN}, {"unsupported", "arn:aws:lambda:example"},
	})
	if err != nil || len(failed) != 1 || failed[0].ID != "unsupported" || failed[0].Code != "InvalidArgument" {
		t.Fatalf("PutTargets = %v, %v, want one unsupported target", failed, err)
	}
	fsys.fail = true
	if _, err := e.RemoveTargets(ctx, bus.ARN, "orders", []string{"a"}); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("remove target error = %v, want permission error", err)
	}
	reopened := openEngine(t, fsys, d)
	for _, engine := range []*Engine{e, reopened} {
		targets, next, err := engine.ListTargets(ctx, bus.ARN, "orders", 1, "")
		if err != nil || next == "" || !slices.Equal(targets, []Target{{"a", topicARN}}) {
			t.Fatalf("first page = %v, %q, %v, want topic and cursor", targets, next, err)
		}
		targets, next, err = engine.ListTargets(ctx, "shop", "orders", 1, next)
		if err != nil || next != "" || !slices.Equal(targets, []Target{{"b", queueARN}}) {
			t.Fatalf("second page = %v, %q, %v, want queue and no cursor", targets, next, err)
		}
	}
	fsys.fail = false
	if err := reopened.SetRuleEnabled(ctx, bus.ARN, "orders", false); err != nil {
		t.Fatal(err)
	}
	reopened = openEngine(t, fsys, d)
	if got, err := reopened.DescribeBus(ctx, bus.ARN); err != nil || got != bus {
		t.Errorf("DescribeBus = %+v, %v, want %+v", got, err, bus)
	}
	rule, err := reopened.DescribeRule(ctx, bus.ARN, "orders")
	if err != nil || rule.State != disabled || rule.Pattern != `{"source":["shop"]}` {
		t.Errorf("DescribeRule = %+v, %v, want disabled shop rule", rule, err)
	}
	requireCode(t, reopened.DeleteRule(ctx, bus.ARN, "orders"), "ValidationException")
	requireCode(t, reopened.DeleteBus(ctx, bus.Name), "ValidationException")
	if failed, err := reopened.RemoveTargets(ctx, bus.ARN, "orders", []string{"a", "b"}); err != nil || len(failed) != 0 {
		t.Fatalf("RemoveTargets = %v, %v, want success", failed, err)
	}
	if err := reopened.DeleteRule(ctx, bus.ARN, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := reopened.DeleteBus(ctx, bus.Name); err != nil {
		t.Fatal(err)
	}
	_, err = openEngine(t, fsys, d).DescribeBus(ctx, bus.Name)
	requireCode(t, err, "ResourceNotFoundException")
}

type failingFS struct {
	vfs.FS
	fail bool
}

func (f *failingFS) CreateTemp() (vfs.TempFile, error) {
	temp, err := f.FS.CreateTemp()
	if err != nil || !f.fail {
		return temp, err
	}
	return failingCommit{temp}, nil
}

type failingCommit struct{ vfs.TempFile }

func (f failingCommit) Commit(string) error { return fs.ErrPermission }
