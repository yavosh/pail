package secret

import (
	"context"
	"maps"
	"slices"
)

// ListNames returns secret names without reading or decrypting their values.
func (e *Engine) ListNames(ctx context.Context) ([]string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(e.records)), nil
}
