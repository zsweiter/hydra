package logger

import (
	"context"
	"log/slog"
	"os"
	"time"
)

// NewSlog adapts a *slog.Logger, so hydra logs through the
// standard library, e.g. as JSON with slog.NewJSONHandler.
func NewSlog(l *slog.Logger) Logger {
	return &slogLogger{l: l, ctx: context.Background()}
}

type slogLogger struct {
	l   *slog.Logger
	ctx context.Context
}

func (s *slogLogger) Debug(msg string, fields ...Fields) {
	s.l.DebugContext(s.ctx, msg, attrs(fields)...)
}

func (s *slogLogger) Info(msg string, fields ...Fields) {
	s.l.InfoContext(s.ctx, msg, attrs(fields)...)
}

func (s *slogLogger) Warn(msg string, fields ...Fields) {
	s.l.WarnContext(s.ctx, msg, attrs(fields)...)
}

func (s *slogLogger) Error(err error, fields ...Fields) {
	s.l.ErrorContext(s.ctx, err.Error(), attrs(fields)...)
}

func (s *slogLogger) Fatal(err error, fields ...Fields) {
	s.l.ErrorContext(s.ctx, err.Error(), append(attrs(fields), slog.Bool("fatal", true))...)
	os.Exit(1)
}

func (s *slogLogger) With(fields Fields) Logger {
	return &slogLogger{l: s.l.With(attrs([]Fields{fields})...), ctx: s.ctx}
}

func (s *slogLogger) WithContext(ctx context.Context) Logger {
	return &slogLogger{l: s.l, ctx: ctx}
}

func attrs(fields []Fields) []any {
	// Sized once: a map of fields is one entry per key, and
	// growing a slice of Attr boxes allocates again per call.
	n := 0
	for _, f := range fields {
		n += len(f)
	}
	out := make([]any, 0, n)
	for _, f := range fields {
		for k, v := range f {
			// Typed constructors skip slog.Any's boxing path.
			var a slog.Attr
			switch v := v.(type) {
			case string:
				a = slog.String(k, v)
			case int:
				a = slog.Int(k, v)
			case int64:
				a = slog.Int64(k, v)
			case uint64:
				a = slog.Uint64(k, v)
			case float64:
				a = slog.Float64(k, v)
			case bool:
				a = slog.Bool(k, v)
			case time.Time:
				a = slog.Time(k, v)
			case time.Duration:
				a = slog.Duration(k, v)
			default:
				a = slog.Any(k, v)
			}
			out = append(out, a)
		}
	}
	return out
}

var _ Logger = (*slogLogger)(nil)
