package redis

import (
	"strconv"
	"strings"
	"time"
)

func nilStr(s *string) any {
	if s == nil {
		return ""
	}
	return *s
}

func millisOrZero(t *time.Time) int64 {
	if t == nil {
		return 0
	}
	return t.UnixMilli()
}

func optMillis(t *time.Time) any {
	if t == nil {
		return 0
	}
	return t.UnixMilli()
}

func parseInt(s string) int64 {
	v, _ := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	return v
}

func page[T any](items []T, offset, limit int) []T {
	if offset >= len(items) {
		return nil
	}
	items = items[offset:]
	if limit > 0 && limit < len(items) {
		items = items[:limit]
	}
	return items
}
