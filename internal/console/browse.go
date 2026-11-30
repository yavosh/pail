package console

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/yavosh/pail/internal/account"
	"github.com/yavosh/pail/internal/topic"
)

const pageSize = 100

func (h *handler) load(ctx context.Context, loc location) (page, error) {
	switch loc.Service {
	case "s3":
		return h.objects(ctx, loc)
	case "sqs":
		return h.queues(ctx, loc)
	case "sns":
		return h.topics(ctx, loc)
	case "events":
		return h.events(ctx, loc)
	case "kms":
		return h.keys(ctx, loc)
	case "secrets":
		return h.secrets(ctx, loc)
	case "cognito":
		return h.pools(ctx, loc)
	case "sts":
		return page{Title: "Caller identity", Facts: []fact{
			{"Account ID", account.ID}, {"User ID", account.ID}, {"ARN", "arn:aws:iam::" + account.ID + ":root"}, {"Region", h.opts.Region},
		}}, nil
	default:
		return page{}, errLocation
	}
}

func link(to location, cells ...string) row { return row{Cells: cells, To: &to} }

func nameFromARN(arn string) string {
	return arn[strings.LastIndexByte(arn, ':')+1:]
}

func date(t time.Time) string      { return t.UTC().Format("2006-01-02 15:04 UTC") }
func epoch(seconds float64) string { return date(time.Unix(int64(seconds), 0)) }

func mapFacts(attrs map[string]string) []fact {
	out := make([]fact, 0, len(attrs))
	for _, name := range slices.Sorted(maps.Keys(attrs)) {
		out = append(out, fact{name, attrs[name]})
	}
	return out
}

func topicFacts(attrs []topic.Attribute) []fact {
	out := make([]fact, 0, len(attrs))
	for _, a := range attrs {
		out = append(out, fact{a.Key, a.Value})
	}
	return out
}

func (h *handler) queues(ctx context.Context, loc location) (page, error) {
	if loc.View == "queue" {
		attrs, err := h.opts.Queues.Attributes(ctx, loc.Name, []string{"All"})
		return page{Title: loc.Name, Facts: mapFacts(attrs)}, err
	}
	if loc.View != "" {
		return page{}, errLocation
	}
	names, next, err := h.opts.Queues.ListQueues(ctx, "", pageSize, loc.Cursor)
	p := page{Title: "Queues", Columns: []string{"Name", "Type"}, Next: next, Empty: "No queues yet."}
	for _, name := range names {
		kind := "Standard"
		if strings.HasSuffix(name, ".fifo") {
			kind = "FIFO"
		}
		p.Rows = append(p.Rows, link(location{View: "queue", Name: name}, name, kind))
	}
	return p, err
}

func (h *handler) topics(ctx context.Context, loc location) (page, error) {
	switch loc.View {
	case "":
		arns, next, err := h.opts.Topics.ListTopics(ctx, loc.Cursor)
		p := page{Title: "Topics", Columns: []string{"Name", "ARN"}, Next: next, Empty: "No topics yet."}
		for _, arn := range arns {
			p.Rows = append(p.Rows, link(location{View: "topic", Name: arn}, nameFromARN(arn), arn))
		}
		return p, err
	case "topic":
		attrs, err := h.opts.Topics.TopicAttributes(ctx, loc.Name)
		if err != nil {
			return page{}, err
		}
		subs, next, err := h.opts.Topics.ListSubscriptionsByTopic(ctx, loc.Name, loc.Cursor)
		p := page{Title: nameFromARN(loc.Name), Columns: []string{"Endpoint", "Protocol", "Subscription"},
			Facts: topicFacts(attrs), Next: next, Empty: "No subscriptions for this topic."}
		for _, sub := range subs {
			r := row{Cells: []string{sub.Endpoint, sub.Protocol, sub.ARN}}
			if strings.HasPrefix(sub.ARN, "arn:") {
				r = link(location{View: "subscription", Name: sub.ARN, Parent: loc.Name}, r.Cells...)
			}
			p.Rows = append(p.Rows, r)
		}
		return p, err
	case "subscription":
		attrs, err := h.opts.Topics.SubscriptionAttributes(ctx, loc.Name)
		return page{Title: "Subscription", Facts: topicFacts(attrs)}, err
	default:
		return page{}, errLocation
	}
}

func (h *handler) keys(ctx context.Context, loc location) (page, error) {
	switch loc.View {
	case "":
		keys, next, err := h.opts.Keys.ListKeys(ctx, pageSize, loc.Cursor)
		p := page{Title: "Keys", Columns: []string{"Key ID", "ARN"}, Next: next, Empty: "No customer-managed keys yet."}
		for _, key := range keys {
			p.Rows = append(p.Rows, link(location{View: "key", Name: key.KeyID}, key.KeyID, key.KeyARN))
		}
		return p, err
	case "key":
		key, err := h.opts.Keys.Describe(ctx, loc.Name)
		return page{Title: key.KeyID, Facts: []fact{
			{"ARN", key.ARN}, {"State", key.KeyState}, {"Description", key.Description}, {"Created", epoch(key.CreationDate)},
			{"Usage", key.KeyUsage}, {"Spec", key.KeySpec}, {"Origin", key.Origin}, {"Key manager", key.KeyManager},
		}}, err
	default:
		return page{}, errLocation
	}
}

func (h *handler) events(ctx context.Context, loc location) (page, error) {
	switch loc.View {
	case "":
		buses, err := h.opts.Events.ListBuses(ctx)
		p := page{Title: "Event buses", Columns: []string{"Name", "Description", "ARN"}}
		for _, bus := range buses {
			p.Rows = append(p.Rows, link(location{View: "bus", Name: bus.Name}, bus.Name, bus.Description, bus.ARN))
		}
		return p, err
	case "bus":
		rules, err := h.opts.Events.ListRules(ctx, loc.Name)
		p := page{Title: loc.Name, Columns: []string{"Rule", "State", "Description"}, Empty: "No rules on this bus."}
		for _, rule := range rules {
			p.Rows = append(p.Rows, link(location{View: "rule", Name: rule.Name, Parent: loc.Name}, rule.Name, rule.State, rule.Description))
		}
		return p, err
	case "rule":
		rule, err := h.opts.Events.DescribeRule(ctx, loc.Parent, loc.Name)
		if err != nil {
			return page{}, err
		}
		targets, _, err := h.opts.Events.ListTargets(ctx, loc.Parent, loc.Name, pageSize, "")
		p := page{Title: rule.Name, Columns: []string{"Target ID", "ARN"}, Empty: "No targets for this rule.",
			Facts: []fact{{"ARN", rule.ARN}, {"State", rule.State}, {"Description", rule.Description}, {"Event pattern", rule.Pattern}}}
		for _, target := range targets {
			p.Rows = append(p.Rows, row{Cells: []string{target.ID, target.ARN}})
		}
		return p, err
	default:
		return page{}, errLocation
	}
}

func (h *handler) secrets(ctx context.Context, loc location) (page, error) {
	switch loc.View {
	case "":
		names, err := h.opts.Secrets.ListNames(ctx)
		p := page{Title: "Secrets", Columns: []string{"Name"}, Empty: "No secrets yet."}
		for _, name := range names {
			p.Rows = append(p.Rows, link(location{View: "secret", Name: name}, name))
		}
		return p, err
	case "secret":
		s, err := h.opts.Secrets.Describe(ctx, loc.Name)
		p := page{Title: s.Name, Columns: []string{"Version ID", "Stages"}, Empty: "No labeled versions.",
			Facts: []fact{{"ARN", s.ARN}, {"Description", s.Description}, {"Created", epoch(s.CreatedDate)},
				{"Last changed", epoch(s.LastChangedDate)}, {"KMS key", cmp.Or(s.KMSKeyID, "Service default")}}}
		for _, id := range slices.Sorted(maps.Keys(s.VersionIDsToStages)) {
			p.Rows = append(p.Rows, row{Cells: []string{id, strings.Join(s.VersionIDsToStages[id], ", ")}})
		}
		return p, err
	default:
		return page{}, errLocation
	}
}

func (h *handler) pools(ctx context.Context, loc location) (page, error) {
	p := page{Title: "User pools", Columns: []string{"Issuer", "Provider", "App clients"}, Empty: "Cognito is not configured on this server."}
	if h.opts.Cognito == nil {
		return p, nil
	}
	pools, err := h.opts.Cognito.ListPools(ctx)
	if err != nil {
		return page{}, err
	}
	for _, pool := range pools {
		if loc.View == "pool" && loc.Name == pool.Issuer {
			return page{Title: "User pool", Facts: []fact{{"Issuer", pool.Issuer},
				{"Provider", pool.Provider}, {"App client IDs", strings.Join(pool.ClientIDs, ", ")},
				{"Password users", strconv.Itoa(pool.UserCount)}}}, nil
		}
		p.Rows = append(p.Rows, link(location{View: "pool", Name: pool.Issuer}, pool.Issuer, pool.Provider, strconv.Itoa(len(pool.ClientIDs))))
	}
	if loc.View != "" {
		return page{}, errLocation
	}
	return p, nil
}
