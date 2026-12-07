package rate

import (
	"context"
	"sync"
	"time"
)

// Bucket is a token bucket. A rate of 0 is unlimited.
// Burst is one second of tokens, so a gateway may use its share immediately
// and is then held to the sustained rate.
type Bucket struct {
	mu      sync.Mutex
	rate    float64
	tokens  float64
	burst   float64
	updated time.Time
	now     func() time.Time
}

func NewBucket(rate int64) *Bucket {
	b := &Bucket{now: time.Now}
	b.set(rate)
	return b
}

func (b *Bucket) Set(rate int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill(b.now())
	b.set(rate)
}

func (b *Bucket) set(rate int64) {
	b.rate = float64(rate)
	if rate <= 0 {
		b.burst = 0
		b.tokens = 0
		return
	}
	b.burst = b.rate
	if b.burst < 1 {
		b.burst = 1
	}
	if b.tokens > b.burst || b.updated.IsZero() {
		b.tokens = b.burst
	}
	if b.updated.IsZero() {
		b.updated = b.now()
	}
}

func (b *Bucket) refill(now time.Time) {
	if b.rate <= 0 {
		b.updated = now
		return
	}
	if b.updated.IsZero() {
		b.updated = now
		b.tokens = b.burst
		return
	}
	elapsed := now.Sub(b.updated).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
		b.updated = now
	}
}

// WaitN blocks until n tokens are available or ctx is cancelled.
func (b *Bucket) WaitN(ctx context.Context, n int) error {
	if n <= 0 {
		return nil
	}
	for n > 0 {
		taken, wait := b.take(n)
		n -= taken
		if n == 0 {
			return nil
		}
		if wait <= 0 {
			wait = time.Millisecond
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
	return nil
}

func (b *Bucket) take(n int) (taken int, wait time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.refill(now)
	if b.rate <= 0 {
		return n, 0
	}
	if b.tokens >= 1 {
		t := int(b.tokens)
		if t > n {
			t = n
		}
		if t < 1 {
			t = 1
		}
		b.tokens -= float64(t)
		return t, 0
	}
	need := 1
	wait = time.Duration(float64(need) / b.rate * float64(time.Second))
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	return 0, wait
}

// Limiter paces both bytes and files. A zero rate is unlimited.
type Limiter struct {
	bytes *Bucket
	files *Bucket
}

func NewLimiter(bps, fps int64) *Limiter {
	return &Limiter{bytes: NewBucket(bps), files: NewBucket(fps)}
}

func (l *Limiter) Set(bps, fps int64) {
	if l == nil {
		return
	}
	l.bytes.Set(bps)
	l.files.Set(fps)
}

func (l *Limiter) WaitBytes(ctx context.Context, n int) error {
	if l == nil {
		return nil
	}
	return l.bytes.WaitN(ctx, n)
}

func (l *Limiter) WaitFile(ctx context.Context) error {
	if l == nil {
		return nil
	}
	return l.files.WaitN(ctx, 1)
}
