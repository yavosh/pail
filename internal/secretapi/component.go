package secretapi

import "log/slog"

func clogSecretapi() *slog.Logger { return slog.With("component", "secretapi") }
