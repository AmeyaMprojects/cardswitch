package breaker

import (
	"errors"
	"sync"
	"testing"
	"time"
)

var errBoom = errors.New("boom")

func fail() error { return errBoom }
func ok() error   { return nil }

func opened(t *testing.T, cooldown time.Duration) *Breaker {
	t.Helper()
	b := New(3, cooldown)
	for range 3 {
		if err := b.Do(fail); !errors.Is(err, errBoom) {
			t.Fatalf("err = %v, want fn's error", err)
		}
	}
	if b.State() != "open" {
		t.Fatalf("state = %s after 3 failures, want open", b.State())
	}
	return b
}

func TestOpenRejectsWithoutCalling(t *testing.T) {
	b := opened(t, time.Hour)
	called := false
	if err := b.Do(func() error { called = true; return nil }); !errors.Is(err, ErrOpen) || called {
		t.Fatalf("err = %v, called = %v; want ErrOpen and no call", err, called)
	}
}

func TestSuccessResetsFailureCount(t *testing.T) {
	b := New(3, time.Hour)
	for _, fn := range []func() error{fail, fail, ok, fail, fail} {
		b.Do(fn)
	}
	if b.State() != "closed" {
		t.Fatal("only consecutive failures may open the breaker")
	}
}

func TestHalfOpenAdmitsOneProbe(t *testing.T) {
	b := opened(t, time.Millisecond)
	time.Sleep(5 * time.Millisecond)

	inProbe, release := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		b.Do(func() error { close(inProbe); <-release; return nil })
	}()
	<-inProbe
	for range 20 {
		if err := b.Do(ok); !errors.Is(err, ErrOpen) {
			t.Fatalf("err = %v while a probe is running, want ErrOpen", err)
		}
	}
	close(release)
	wg.Wait()
	if b.State() != "closed" {
		t.Fatalf("state = %s after a successful probe, want closed", b.State())
	}
}

func TestFailedProbeReopens(t *testing.T) {
	b := opened(t, 20*time.Millisecond)
	time.Sleep(25 * time.Millisecond)
	b.Do(fail)
	if err := b.Do(ok); !errors.Is(err, ErrOpen) {
		t.Fatalf("err = %v right after a failed probe, want ErrOpen", err)
	}
}

func TestPanickingProbeDoesNotWedge(t *testing.T) {
	b := opened(t, time.Millisecond)
	time.Sleep(5 * time.Millisecond)
	func() {
		defer func() { recover() }()
		b.Do(func() error { panic("probe") })
	}()
	time.Sleep(5 * time.Millisecond)
	if err := b.Do(ok); err != nil {
		t.Fatalf("err = %v, want a new probe to be admitted", err)
	}
}

func TestLateResultDoesNotCloseOpenBreaker(t *testing.T) {
	b := New(1, time.Hour)
	b.Do(func() error {
		b.Do(fail) // opens the breaker while the outer call is in flight
		return nil
	})
	if b.State() != "open" {
		t.Fatalf("state = %s, want open: a call from before the opening must not close it", b.State())
	}
}
