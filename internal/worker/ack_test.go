package worker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage/memory"
)

type failingAcks struct{ *memory.Storage }

func (failingAcks) AckJobs(context.Context, []string) error { return errors.New("store down") }

// errorLog records the errors logged.
type errorLog struct {
	logger.Logger
	mu   sync.Mutex
	errs []error
}

func (l *errorLog) Error(err error, _ ...logger.Fields) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, err)
}

// A failed ack is logged: the job runs again once its lease
// expires, and the log says why.
func TestFailedAckIsLogged(t *testing.T) {
	log := &errorLog{Logger: logger.Nop()}
	p := NewPool(NewRegistry(), failingAcks{memory.New()}, Config{Logger: log})
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	p.acks <- "j1"
	if err := p.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.errs) != 1 || !strings.Contains(log.errs[0].Error(), "ack jobs: store down") {
		t.Fatalf("logged %v, want the failed ack", log.errs)
	}
	if n := p.AcksFailed(); n != 1 {
		t.Fatalf("%d failed acks counted, want 1", n)
	}
}
