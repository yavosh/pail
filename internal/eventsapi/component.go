package eventsapi

import "log/slog"

func clogEventsapi() *slog.Logger { return slog.With("component", "eventsapi") }
