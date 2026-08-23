package jitterbreaker

import (
	"context"
	"time"

	"github.com/LYH2263/go-jitterbreaker/internal/errs"
)

func (r *Registry) Execute(ctx context.Context, target string, fn func(context.Context) error) (CallResult, error) {
	if r.closed.Load() {
		return CallResult{Target: target}, ErrClosed
	}
	r.calls.Add(1)

	r.mu.Lock()
	if r.closed.Load() {
		r.mu.Unlock()
		return CallResult{Target: target}, ErrClosed
	}
	b := r.ensureLocked(target)
	r.mu.Unlock()

	start := r.clock.Now()
	allowed, retryAfter, err := b.allow(ctx)
	if !allowed {
		r.shortCircuited.Add(1)
		return CallResult{
			Target: target, Allowed: false, State: b.StateNow(),
			RetryAfter: retryAfter, Err: err,
		}, err
	}

	if err := ctx.Err(); err != nil {
		return CallResult{Target: target, Allowed: true, State: b.StateNow()}, err
	}
	if r.closed.Load() {
		return CallResult{Target: target}, ErrClosed
	}
	callErr := fn(ctx)
	lat := r.clock.Now().Sub(start)
	b.record(callErr == nil)

	res := CallResult{Target: target, Allowed: true, State: b.StateNow(), Latency: lat, Err: callErr}
	if r.auditor != nil {
		_ = r.auditor.Write("execute", target, b.StateNow().String(), map[string]any{"latency_ms": lat.Milliseconds()})
	}
	return res, callErr
}

func (r *Registry) Allow(target string) (bool, time.Duration, error) {
	if r.closed.Load() {
		return false, 0, ErrClosed
	}
	r.mu.RLock()
	b, ok := r.breakers[target]
	r.mu.RUnlock()
	if !ok {
		return true, 0, nil
	}
	return b.allow(context.Background())
}

func (b *Breaker) allow(ctx context.Context) (bool, time.Duration, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maybeAdvanceLocked()
	switch b.state {
	case StateClosed:
		return true, 0, nil
	case StateOpen:
		wait := time.Until(b.nextProbe)
		if wait > 0 {
			return false, wait, errs.ErrOpen
		}
		b.transitionHalfOpenLocked()
		fallthrough
	case StateHalfOpen:
		if b.halfOpenInFlight >= b.policy.HalfOpenMax {
			return false, time.Until(b.nextProbe), errs.ErrProbeDenied
		}
		b.halfOpenInFlight++
		return true, 0, nil
	default:
		return false, 0, errs.ErrInvalid
	}
}

func (b *Breaker) record(ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ok {
		b.window.RecordSuccess()
		if b.state == StateHalfOpen {
			b.successes++
			if b.successes >= b.policy.SuccessThreshold {
				b.transitionClosedLocked()
			}
			b.halfOpenInFlight--
			return
		}
		return
	}
	b.window.RecordFailure()
	b.failures++
	if b.state == StateHalfOpen {
		b.halfOpenInFlight--
		b.transitionOpenLocked()
		return
	}
	if b.window.Failures() >= b.policy.FailureThreshold {
		b.transitionOpenLocked()
	}
}
