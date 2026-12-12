package hydra

import (
	"context"
	"fmt"
	"time"

	"github.com/zsweiter/hydra/domain"
)

func (q *queue) Submit(ctx context.Context, queueName QueueName, job Job) error {
	if !q.isRunning.Load() {
		return fmt.Errorf("queue is not running")
	}

	if err := ValidateGroup(job.Group); err != nil {
		return err
	}

	job.Queue = queueName
	if job.RunAt.IsZero() {
		job.RunAt = time.Now().UTC()
	}
	if job.ID == "" {
		id, err := domain.New()
		if err != nil {
			return fmt.Errorf("generate id: %w", err)
		}
		job.ID = id.String()
	}
	if job.MaxAttempts == 0 {
		job.MaxAttempts = q.cfg.MaxRetries
	}
	if job.Backoff.Type == 0 && job.Backoff.BaseMs == 0 {
		job.Backoff = DefaultBackoff()
	}

	if err := q.storage.SaveJob(ctx, &job); err != nil {
		return fmt.Errorf("persist job: %w", err)
	}

	q.dispatcher.Signal()
	return nil
}

func (q *queue) RemoveJob(ctx context.Context, queueName QueueName, jobID string) error {
	if !q.isRunning.Load() {
		return fmt.Errorf("queue is not running")
	}

	return q.storage.RemoveJob(ctx, queueName, jobID)
}

func (q *queue) Handle(queueName QueueName, worker Worker) {
	q.registry.Register(queueName, worker)
}

func (q *queue) Process(queueName QueueName, processor Processor) {
	q.registry.Register(queueName, processor.Handle)
}

func (q *queue) HandleDirect(queueName QueueName, worker DirectWorker) {
	q.direct.Store(queueName, worker)
}

// Pause stops jobs of a queue from being claimed, on every
// instance sharing the storage.
func (q *queue) Pause(ctx context.Context, queueName QueueName) error {
	if err := q.storage.SetQueuePaused(ctx, queueName, true); err != nil {
		return fmt.Errorf("pause queue: %w", err)
	}
	return q.refreshPausedQueues(ctx)
}

func (q *queue) Resume(ctx context.Context, queueName QueueName) error {
	if err := q.storage.SetQueuePaused(ctx, queueName, false); err != nil {
		return fmt.Errorf("resume queue: %w", err)
	}
	if err := q.refreshPausedQueues(ctx); err != nil {
		return err
	}

	q.dispatcher.Signal()
	return nil
}

func (q *queue) refreshPausedQueues(ctx context.Context) error {
	paused, err := q.storage.PausedQueues(ctx)
	if err != nil {
		return fmt.Errorf("load paused queues: %w", err)
	}

	q.dispatcher.SetPausedQueues(paused)
	return nil
}

func (q *queue) ListJobs(ctx context.Context, query JobQuery) ([]*Job, error) {
	return q.storage.ListJobs(ctx, query)
}

func (q *queue) ListDLQ(ctx context.Context, queueName QueueName) ([]DeadLetter, error) {
	return q.storage.ListDLQ(ctx, queueName)
}

func (q *queue) RequeueDLQ(ctx context.Context, jobID string) error {
	if err := q.storage.RequeueDLQ(ctx, jobID); err != nil {
		return err
	}

	q.dispatcher.Signal()
	return nil
}
