package eventbridge

import "log/slog"

func clogEventbridge() *slog.Logger { return slog.With("component", "eventbridge") }
