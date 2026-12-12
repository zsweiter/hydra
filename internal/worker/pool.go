package worker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zsweiter/hydra/domain"
	"github.com/zsweiter/hydra/pkg/logger"
	"github.com/zsweiter/hydra/storage"
)

// Pool is an elastic worker pool that dynamically adjusts
// the number of active workers based on the job backlog.
//
// It receives jobs from the Dispatcher through a buffered
// channel and executes the registered handler for each job's
// queue.
//
// Scaling is signal-based: after processing a job, a worker
// checks for backlog and spawns additional temporary workers
// as needed. No timer ticker, no polling — zero CPU when idle.
type Pool struct {
	registry         *Registry
	storage          storage.Storage
	jobChan          chan *domain.Job
	activeWorkers    atomic.Int32
	minWorkers       int
	maxWorkers       int
	leaseTTL         time.Duration
	scaleDownIdle    time.Duration
	scaleUpThreshold float64
	bufCap           int
	onRetry          func(nextRunAt time.Time)
	log              logger.Logger
	stopChan         chan struct{}
	wg               sync.WaitGroup

	// acks feeds the acker, which acknowledges completed jobs
	// in batches.
	acks       chan string
	ackerDone  chan struct{}
	acksFailed atomic.Int64

	// interrupter releases jobs whose data changed while they
	// ran (nil when the store cannot). running holds how to stop
	// the jobs this pool runs, and interrupted the jobs told so
	// that are not running here (waiting in the channel, or on
	// another instance), until a lease would have expired.
	interrupter storage.RunningJobInterrupter
	runMu       sync.Mutex
	running     map[string]context.CancelCauseFunc
	interrupted map[string]time.Time
}

// ackBatch caps how many jobs one AckJobs call acknowledges.
const ackBatch = 256

// Config holds configuration for the worker pool.
type Config struct {
	MinWorkers    int
	MaxWorkers    int
	LeaseTTL      time.Duration
	ScaleDownIdle time.Duration

	// ScaleUpThreshold is the channel occupancy (0.0–1.0) that
	// triggers spawning a temporary worker. Default 0.25.
	ScaleUpThreshold float64

	// OnRetry is called when a job fails and is rescheduled
	// for retry. The nextRunAt is the time the job will be
	// eligible for claiming again.
	OnRetry func(nextRunAt time.Time)

	// Logger reports dead letters, handler panics and failures
	// to record a job's outcome. Default: none.
	Logger logger.Logger
}

// NewPool creates an elastic worker pool.
func NewPool(registry *Registry, s storage.Storage, cfg Config) *Pool {
	if cfg.MinWorkers <= 0 {
		cfg.MinWorkers = 1
	}
	if cfg.MaxWorkers < cfg.MinWorkers {
		cfg.MaxWorkers = cfg.MinWorkers
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 30 * time.Second
	}
	if cfg.ScaleDownIdle <= 0 {
		cfg.ScaleDownIdle = 10 * time.Second
	}
	if cfg.ScaleUpThreshold <= 0 {
		cfg.ScaleUpThreshold = 0.25
	}

	if cfg.Logger == nil {
		cfg.Logger = logger.Nop()
	}

	chanSize := max(cfg.MaxWorkers*4, 16)
	interrupter, _ := s.(storage.RunningJobInterrupter)

	return &Pool{
		interrupter:      interrupter,
		running:          make(map[string]context.CancelCauseFunc),
		interrupted:      make(map[string]time.Time),
		registry:         registry,
		storage:          s,
		jobChan:          make(chan *domain.Job, chanSize),
		minWorkers:       cfg.MinWorkers,
		maxWorkers:       cfg.MaxWorkers,
		leaseTTL:         cfg.LeaseTTL,
		scaleDownIdle:    cfg.ScaleDownIdle,
		scaleUpThreshold: cfg.ScaleUpThreshold,
		bufCap:           chanSize,
		onRetry:          cfg.OnRetry,
		log:              cfg.Logger,
		stopChan:         make(chan struct{}),
		acks:             make(chan string, ackBatch*4),
		ackerDone:        make(chan struct{}),
	}
}

// Start launches the pool's permanent workers.
func (p *Pool) Start(_ context.Context) error {
	go p.runAcker()
	for i := 0; i < p.minWorkers; i++ {
		p.spawnWorker(true)
	}

	return nil
}

// Stop gracefully shuts down the pool, once the jobs already
// processed are acknowledged.
func (p *Pool) Stop(_ context.Context) error {
	close(p.stopChan)
	p.wg.Wait()
	close(p.acks)
	<-p.ackerDone
	return nil
}

// runAcker acknowledges completed jobs. It takes every ack
// waiting, up to ackBatch, per AckJobs call: one at a time
// when idle, so a lone job is not delayed, and in batches
// under load, so acks cost a fraction of a round trip each.
// A failed ack leaves the lease to expire; the job is then
// processed again (at least once).
func (p *Pool) runAcker() {
	defer close(p.ackerDone)
	batch := make([]string, 0, ackBatch)
	for id := range p.acks {
		batch = append(batch[:0], id)
	drain:
		for len(batch) < ackBatch {
			select {
			case id, ok := <-p.acks:
				if !ok {
					break drain
				}
				batch = append(batch, id)
			default:
				break drain
			}
		}
		if err := p.storage.AckJobs(context.Background(), batch); err != nil {
			p.acksFailed.Add(int64(len(batch)))
			p.log.Error(fmt.Errorf("ack jobs: %w", err), logger.Fields{
				"jobs": len(batch), "retry": "when their leases expire",
			})
		}
	}
}

// JobChan returns the channel where the Dispatcher sends jobs.
func (p *Pool) JobChan() chan<- *domain.Job {
	return p.jobChan
}

// ActiveWorkers returns the current number of active workers.
func (p *Pool) ActiveWorkers() uint64 {
	return uint64(p.activeWorkers.Load())
}

// AcksFailed returns how many completed jobs could not be
// acknowledged: they run again once their leases expire.
func (p *Pool) AcksFailed() int64 {
	return p.acksFailed.Load()
}

func (p *Pool) spawnWorker(permanent bool) {
	p.activeWorkers.Add(1)
	p.wg.Add(1)

	go func() {
		defer p.activeWorkers.Add(-1)
		defer p.wg.Done()
		p.runWorker(permanent)
	}()
}

func (p *Pool) runWorker(permanent bool) {
	var idleTimer *time.Timer
	var idleC <-chan time.Time

	if !permanent {
		idleTimer = time.NewTimer(p.scaleDownIdle)
		idleC = idleTimer.C
		defer idleTimer.Stop()
	}

	for {
		if !permanent && idleC != nil {
			if !idleTimer.Stop() {
				select {
				case <-idleTimer.C:
				default:
				}
			}
			idleTimer.Reset(p.scaleDownIdle)
		}

		select {
		case job := <-p.jobChan:
			p.processJob(job)
			p.maybeScale()

		case <-idleC:
			return

		case <-p.stopChan:
			return
		}
	}
}

func (p *Pool) processJob(job *domain.Job) {
	defer func() {
		if r := recover(); r != nil {
			err := fmt.Errorf("panic in handler: %v", r)
			fields := jobFields(job, err)
			fields["stack"] = string(debug.Stack())
			p.log.Error(err, fields)
			p.fail(context.Background(), job, err)
		}
	}()

	// Only jobs of a schedule can be interrupted: the others
	// skip the cost of a cancellable context and its tracking.
	ctx, cancel := context.Background(), context.CancelCauseFunc(func(error) {})
	if p.interrupter != nil && job.ScheduleID != nil {
		ctx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)
		if p.track(job.ID, cancel) {
			// Its data changed before it started: run it again,
			// with the new data, instead of this one.
			p.release(job)
			return
		}
		defer p.untrack(job.ID)
	}

	worker := p.registry.Next(job.Queue)
	if worker == nil {
		p.fail(ctx, job, errNoHandler)
		return
	}

	// The heartbeat stops however the handler returns, a panic
	// included: otherwise it would extend the lease forever.
	err := func() error {
		defer p.heartbeat(job.ID, cancel)()
		return worker(ctx, job)
	}()

	switch {
	case err == nil:
		// Even if interrupted meanwhile: it completed, with the
		// data it had.
		p.acks <- job.ID
	case errors.Is(context.Cause(ctx), storage.ErrInterrupted):
		// Stopped because its data changed: not a failure.
		p.release(job)
	default:
		p.fail(ctx, job, err)
	}
}

// fail records a failed attempt of job, with cause: retried, or
// dead-lettered.
func (p *Pool) fail(ctx context.Context, job *domain.Job, cause error) {
	result, err := p.storage.FailJob(ctx, job, cause)
	switch {
	case err != nil:
		// Its lease stays until it expires, and the job is
		// recovered then.
		p.log.Error(fmt.Errorf("record failure of job %s: %w", job.ID, err), jobFields(job, cause))
	case result.Action == storage.FailActionRetry:
		if p.onRetry != nil {
			p.onRetry(result.NextRunAt)
		}
	case result.Action == storage.FailActionDeadLetter:
		p.log.Warn("job dead-lettered", jobFields(job, cause))
	}
}

// jobFields describes job and why it failed for the log.
func jobFields(job *domain.Job, cause error) logger.Fields {
	fields := logger.Fields{"job": job.ID, "queue": string(job.Queue), "attempts": job.Attempts, "error": cause.Error()}
	if job.ScheduleID != nil {
		fields["schedule"] = *job.ScheduleID
	}

	return fields
}

// heartbeat extends the lease of a running job every third of
// LeaseTTL, so a job that outlives the TTL is not recovered as
// an orphan and run twice. The returned func stops it; once it
// returns, no extension is running or will run.
//
// It uses a timer rather than a goroutine per job: most jobs
// finish long before their first extension is due.
func (p *Pool) heartbeat(jobID string, cancel context.CancelCauseFunc) func() {
	interval := p.leaseTTL / 3
	h := &leaseHeartbeat{}
	h.mu.Lock()
	h.timer = time.AfterFunc(interval, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.stopped {
			return
		}
		if err := p.storage.ExtendLease(context.Background(), jobID, p.leaseTTL); errors.Is(err, storage.ErrInterrupted) {
			// Its data changed on another instance.
			cancel(storage.ErrInterrupted)
		}
		h.timer.Reset(interval)
	})

	h.mu.Unlock()

	return func() {
		h.mu.Lock()
		h.stopped = true
		h.timer.Stop()
		h.mu.Unlock()
	}
}

// Interrupt stops the jobs given new data while they run (see
// storage.RunningJobInterrupter): their context is cancelled
// with cause storage.ErrInterrupted, and once their handler
// returns an error they are released to run again with the new
// data, without counting an attempt. A job not running here yet
// is released when it would start. Jobs running on other
// instances learn at their next lease extension.
func (p *Pool) Interrupt(jobIDs []string) {
	now := time.Now()
	p.runMu.Lock()
	defer p.runMu.Unlock()
	for id, at := range p.interrupted {
		if now.Sub(at) > p.leaseTTL {
			delete(p.interrupted, id)
		}
	}

	for _, id := range jobIDs {
		if cancel, ok := p.running[id]; ok {
			cancel(storage.ErrInterrupted)
		} else {
			p.interrupted[id] = now
		}
	}
}

// track records a job starting, and reports whether it was
// interrupted before.
func (p *Pool) track(jobID string, cancel context.CancelCauseFunc) bool {
	p.runMu.Lock()
	defer p.runMu.Unlock()
	if _, ok := p.interrupted[jobID]; ok {
		delete(p.interrupted, jobID)
		return p.interrupter != nil
	}

	p.running[jobID] = cancel
	return false
}

func (p *Pool) untrack(jobID string) {
	p.runMu.Lock()
	delete(p.running, jobID)
	p.runMu.Unlock()
}

// release puts an interrupted job back to run with its new data.
// If that fails (its lease was lost meanwhile), the lease
// expires and the job is recovered, with the new data too.
func (p *Pool) release(job *domain.Job) {
	if p.interrupter == nil {
		return
	}
	if err := p.interrupter.ReleaseJob(context.Background(), job.ID); err != nil {
		// Its lease stays until it expires, and the job is
		// recovered then, with the new data too.
		p.log.Error(fmt.Errorf("release interrupted job %s: %w", job.ID, err), logger.Fields{"job": job.ID, "queue": string(job.Queue)})
		return
	}

	p.log.Debug("job interrupted: its data changed, running it again", logger.Fields{"job": job.ID, "queue": string(job.Queue)})
	if p.onRetry != nil {
		p.onRetry(time.Now())
	}
}

type leaseHeartbeat struct {
	mu      sync.Mutex
	timer   *time.Timer
	stopped bool
}

// maybeScale spawns a temporary worker when channel occupancy
// exceeds ScaleUpThreshold. Called by workers after processing
// a job. Workers self-destruct after ScaleDownIdle of inactivity.
func (p *Pool) maybeScale() {
	active := p.activeWorkers.Load()
	if active >= int32(p.maxWorkers) {
		return
	}

	occupancy := float64(len(p.jobChan)) / float64(p.bufCap)
	if occupancy < p.scaleUpThreshold {
		return
	}

	// Spawn a temporary worker that will self-destruct
	// after scaleDownIdle of inactivity.
	p.spawnWorker(false)
}

var errNoHandler = &noHandlerError{}

type noHandlerError struct{}

func (e *noHandlerError) Error() string {
	return "no handler registered for queue"
}
