package cognito

import (
	"context"
	"maps"
	"slices"
)

// PoolSummary describes a configured pool without private client or user data.
type PoolSummary struct {
	Issuer    string
	ClientIDs []string
	UserCount int
	Provider  string
}

// ListPools returns pool summaries ordered by auth hostname.
func (e *Engine) ListPools(ctx context.Context) ([]PoolSummary, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pools := make([]PoolSummary, 0, len(e.pools))
	for _, host := range slices.Sorted(maps.Keys(e.pools)) {
		p := e.pools[host]
		provider := "Password"
		switch {
		case p.mockProvider != nil:
			provider = "Mock account picker"
		case p.provider != nil:
			provider = "OpenID Connect"
		}
		pools = append(pools, PoolSummary{
			Issuer: p.issuer, ClientIDs: slices.Sorted(maps.Keys(p.clients)),
			UserCount: len(p.users), Provider: provider,
		})
	}
	return pools, nil
}
