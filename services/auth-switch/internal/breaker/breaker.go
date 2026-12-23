package breaker

import (
	"errors"
	"sync"
	"time"
)

var ErrOpen = errors.New("circuit open")

type state int

const (
	closed state = iota
	open
	halfOpen
)

// Breaker is a minimal consecutive-failure circuit breaker. After threshold
// failures in a row it opens and rejects calls for cooldown. Then it lets one
// probe call through: success closes it, failure opens it again.
type Breaker struct {
	mu        sync.Mutex
	state     state
	failures  int
	threshold int
	cooldown  time.Duration
	openedAt  time.Time
}

func New(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{threshold: threshold, cooldown: cooldown}
}

// Do runs fn unless the breaker is open or another caller is probing.
func (b *Breaker) Do(fn func() error) error {
	probe, err := b.admit()
	if err != nil {
		return err
	}
	// If fn panics, count it as a failure; otherwise a panicking probe would
	// leave the breaker half-open, rejecting every call, forever.
	failed := true
	defer func() { b.record(probe, failed) }()
	err = fn()
	failed = err != nil
	return err
}

// admit decides whether a call may run, and whether it is the probe.
func (b *Breaker) admit() (probe bool, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case b.state == closed:
		return false, nil
	case b.state == open && time.Since(b.openedAt) >= b.cooldown:
		b.state = halfOpen
		return true, nil
	default:
		return false, ErrOpen
	}
}

func (b *Breaker) record(probe, failed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !probe && b.state != closed {
		return // started before the breaker opened; only the probe decides now
	}
	if !failed {
		b.state, b.failures = closed, 0
		return
	}
	b.failures++
	if probe || b.failures >= b.threshold {
		b.state, b.openedAt = open, time.Now()
	}
}

// State returns "closed", "open" or "half-open".
func (b *Breaker) State() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return [...]string{closed: "closed", open: "open", halfOpen: "half-open"}[b.state]
}
