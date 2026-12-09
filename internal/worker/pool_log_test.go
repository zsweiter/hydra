package worker

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage/memory"
)

// recordLog keeps the level and fields of each record.
type recordLog struct {
	mu      sync.Mutex
	records []logRecord
}

type logRecord struct {
	level, msg string
	fields     logger.Fields
}

func (l *recordLog) add(level, msg string, fields []logger.Fields) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := logRecord{level: level, msg: msg, fields: logger.Fields{}}
	for _, f := range fields {
		maps.Copy(r.fields, f)
	}
	l.records = append(l.records, r)
}

func (l *recordLog) Debug(msg string, f ...logger.Fields) { l.add("debug", msg, f) }
func (l *recordLog) Info(msg string, f ...logger.Fields)  { l.add("info", msg, f) }
func (l *recordLog) Warn(msg string, f ...logger.Fields)  { l.add("warn", msg, f) }
func (l *recordLog) Error(err error, f ...logger.Fields)  { l.add("error", err.Error(), f) }
func (l *recordLog) Fatal(err error, f ...logger.Fields)  { l.add("fatal", err.Error(), f) }
func (l *recordLog) With(logger.Fields) logger.Logger     { return l }
func (l *recordLog) WithContext(context.Context) logger.Logger {
	return l
}

func (l *recordLog) levels() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, r := range l.records {
		out = append(out, r.level+": "+r.msg)
	}
	return out
}

// claimOne saves a job allowed one attempt and claims it.
func claimOne(t *testing.T, store *memory.Storage) *domain.Job {
	t.Helper()
	ctx := context.Background()
	job := domain.NewJob("j1", "j", []byte("v"), nil)
	job.Queue, job.MaxAttempts = "q", 1
	if err := store.SaveJob(ctx, &job); err != nil {
		t.Fatal(err)
	}
	leased, err := store.ClaimJobs(ctx, "q", "w", 1, time.Minute)
	if err != nil || len(leased) != 1 {
		t.Fatalf("claimed %d, %v", len(leased), err)
	}
	return leased[0].Job
}

func TestDeadLetterIsLoggedAsWarning(t *testing.T) {
	store := memory.New()
	job := claimOne(t, store)
	reg := NewRegistry()
	reg.Register("q", func(context.Context, *domain.Job) error { return errors.New("boom") })
	logs := &recordLog{}
	p := NewPool(reg, store, Config{LeaseTTL: time.Minute, Logger: logs})

	p.processJob(job)

	if got := logs.levels(); len(got) != 1 || got[0] != "warn: job dead-lettered" {
		t.Fatalf("logged %v, want one dead-letter warning", got)
	}
	if f := logs.records[0].fields; f["job"] != "j1" || f["queue"] != "q" || f["error"] != "boom" {
		t.Fatalf("fields %v", f)
	}
}

func TestHandlerPanicIsLoggedAsError(t *testing.T) {
	store := memory.New()
	job := claimOne(t, store)
	reg := NewRegistry()
	reg.Register("q", func(context.Context, *domain.Job) error { panic("kaboom") })
	logs := &recordLog{}
	p := NewPool(reg, store, Config{LeaseTTL: time.Minute, Logger: logs})

	p.processJob(job)

	got := logs.levels()
	if len(got) != 2 || got[0] != "error: panic in handler: kaboom" || got[1] != "warn: job dead-lettered" {
		t.Fatalf("logged %v, want the panic as an error, then the dead letter", got)
	}
	if s, _ := logs.records[0].fields["stack"].(string); s == "" {
		t.Fatal("panic logged without its stack")
	}
}
