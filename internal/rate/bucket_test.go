package rate

import (
	"context"
	"testing"
	"time"
)

func TestBucketUnlimited(t *testing.T) {
	b := NewBucket(0)
	if err := b.WaitN(context.Background(), 1<<20); err != nil {
		t.Fatal(err)
	}
}

func TestBucketContext(t *testing.T) {
	b := NewBucket(1) // 1 token/sec, burst starts full so drain it
	if err := b.WaitN(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := b.WaitN(ctx, 1)
	if err == nil {
		t.Fatal("expected context error once the burst is spent")
	}
}

func TestLimiterSet(t *testing.T) {
	l := NewLimiter(0, 0)
	l.Set(1_000_000, 1_000)
	if err := l.WaitFile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := l.WaitBytes(context.Background(), 100); err != nil {
		t.Fatal(err)
	}
}
