package stsapi

import "log/slog"

func clogStsapi() *slog.Logger { return slog.With("component", "stsapi") }
