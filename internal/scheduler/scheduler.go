package scheduler

import (
	"context"
	"log"
	"sync"

	"github.com/alishttt/alert-scheduler/internal/alerts"
	"github.com/robfig/cron/v3"
)

const maxConcurrentRuns = 10

type Scheduler struct {
	store   *alerts.Store
	webhook webhookSender
	cron    *cron.Cron
	entries map[int64]cron.EntryID // alert ID → cron entry ID
	mu      sync.Mutex

	// semaphore limits concurrent SQL executions to protect the DB
	sem  chan struct{}
	wg   sync.WaitGroup
}

func New(store *alerts.Store, wh webhookSender) *Scheduler {
	return &Scheduler{
		store:   store,
		webhook: wh,
		cron:    cron.New(),
		entries: make(map[int64]cron.EntryID),
		sem:     make(chan struct{}, maxConcurrentRuns),
	}
}

// Start loads all enabled alerts and begins cron ticking.
func (s *Scheduler) Start() error {
	ctx := context.Background()
	list, err := s.store.ListEnabled(ctx)
	if err != nil {
		return err
	}
	for _, a := range list {
		if err := s.add(a); err != nil {
			log.Printf("scheduler: skip alert %d (%s): %v", a.ID, a.Name, err)
		}
	}
	s.cron.Start()
	return nil
}

// Stop waits for in-flight runs to finish (up to ctx deadline) then halts.
func (s *Scheduler) Stop(ctx context.Context) {
	s.cron.Stop()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		log.Println("scheduler: shutdown timeout, some runs may be incomplete")
	}
}

// Add registers an alert in the scheduler.
func (s *Scheduler) Add(a *alerts.Alert) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.add(a)
}

// Remove unregisters an alert from the scheduler.
func (s *Scheduler) Remove(alertID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if eid, ok := s.entries[alertID]; ok {
		s.cron.Remove(eid)
		delete(s.entries, alertID)
	}
}

// Reschedule removes and re-adds an alert (used after PUT).
func (s *Scheduler) Reschedule(a *alerts.Alert) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if eid, ok := s.entries[a.ID]; ok {
		s.cron.Remove(eid)
		delete(s.entries, a.ID)
	}
	if !a.Enabled {
		return nil
	}
	return s.add(a)
}

// RunNow executes an alert immediately outside of the cron schedule.
func (s *Scheduler) RunNow(ctx context.Context, a *alerts.Alert) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.sem <- struct{}{}
		defer func() { <-s.sem }()
		RunAlert(ctx, a, s.store.DB(), s.store, s.webhook)
	}()
}

func (s *Scheduler) add(a *alerts.Alert) error {
	// capture loop variable for the goroutine closure
	alert := *a
	eid, err := s.cron.AddFunc(a.Schedule, func() {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.sem <- struct{}{}
			defer func() { <-s.sem }()
			log.Printf("scheduler: running alert %d (%s)", alert.ID, alert.Name)
			RunAlert(context.Background(), &alert, s.store.DB(), s.store, s.webhook)
		}()
	})
	if err != nil {
		return err
	}
	s.entries[a.ID] = eid
	return nil
}
