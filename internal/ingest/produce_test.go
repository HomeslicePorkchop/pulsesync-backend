package ingest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestAsyncProduceReturnsKafkaResult(t *testing.T) {
	want := errors.New("record too large")
	produce := asyncProduce(func(_ context.Context, _ *kgo.Record, promise func(*kgo.Record, error)) {
		go promise(nil, want)
	}, time.Second)
	if err := produce(t.Context(), []byte("k"), []byte("v")); !errors.Is(err, want) {
		t.Errorf("err = %v, want %v", err, want)
	}
}

func TestAsyncProduceGivesUpAfterWait(t *testing.T) {
	// Like a broker that took the request and never answered.
	produce := asyncProduce(func(context.Context, *kgo.Record, func(*kgo.Record, error)) {}, 50*time.Millisecond)
	start := time.Now()
	err := produce(t.Context(), []byte("k"), []byte("v"))
	if !errors.Is(err, errProduceTimeout) || time.Since(start) > time.Second {
		t.Errorf("err = %v after %v, want errProduceTimeout after about 50ms", err, time.Since(start))
	}
}

func TestAsyncProduceLatePromiseDoesNotBlock(t *testing.T) {
	var promise func(*kgo.Record, error)
	produce := asyncProduce(func(_ context.Context, _ *kgo.Record, p func(*kgo.Record, error)) {
		promise = p
	}, 10*time.Millisecond)
	if err := produce(t.Context(), []byte("k"), []byte("v")); !errors.Is(err, errProduceTimeout) {
		t.Fatalf("err = %v, want errProduceTimeout", err)
	}
	// franz-go calls every promise eventually, on its single promise
	// goroutine; one nobody waits for any more must not block it.
	done := make(chan struct{})
	go func() {
		promise(nil, nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("a promise after the timeout blocked")
	}
}

func TestAsyncProduceNeverGivesKafkaACancellableContext(t *testing.T) {
	var recordCtx context.Context
	produce := asyncProduce(func(ctx context.Context, _ *kgo.Record, _ func(*kgo.Record, error)) {
		recordCtx = ctx
	}, time.Minute)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := produce(ctx, []byte("k"), []byte("v")); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled once the request is gone", err)
	}
	// Cancelling a buffered record's context fails its whole batch, including
	// other devices' frames, so franz-go must get a context that never ends.
	if recordCtx.Done() != nil {
		t.Error("franz-go was given a cancellable context")
	}
}
