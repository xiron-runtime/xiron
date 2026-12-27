package event

import (
	"context"
	"testing"
	"time"

	"github.com/xiron-runtime/xiron/shared/types/core"
)

func TestSubscribeExecutionScopesToExecution(t *testing.T) {
	bus := NewBus()
	ctx := context.Background()

	execA := core.NewID("exec_")
	execB := core.NewID("exec_")

	all, err := bus.Subscribe(All, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer all.Close()
	scoped, err := bus.SubscribeExecution(execA, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer scoped.Close()

	if err := bus.Publish(ctx, New(ExecutionStarted, execA, "", "", ExecutionStartedPayload{})); err != nil {
		t.Fatal(err)
	}
	if err := bus.Publish(ctx, New(ExecutionStarted, execB, "", "", ExecutionStartedPayload{})); err != nil {
		t.Fatal(err)
	}

	allGot := []core.ID{(<-all.Events()).Metadata.ExecutionID, (<-all.Events()).Metadata.ExecutionID}
	if allGot[0] != execA || allGot[1] != execB {
		t.Fatalf("all subscription expected [execA, execB], got %v", allGot)
	}
	if got := <-scoped.Events(); got.Metadata.ExecutionID != execA {
		t.Fatalf("execution subscription expected execA, got %s", got.Metadata.ExecutionID)
	}
}

func TestSubscribeExecutionUnsubscribeClosesChannel(t *testing.T) {
	bus := NewBus()
	exec := core.NewID("exec_")

	scoped, err := bus.SubscribeExecution(exec, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := scoped.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := <-scoped.Events(); ok {
		t.Fatal("expected channel closed after unsubscribe")
	}

	if err := bus.Publish(context.Background(), New(ExecutionStarted, exec, "", "", ExecutionStartedPayload{})); err != nil {
		t.Fatalf("publish after unsubscribe must not fail: %v", err)
	}
}

func TestSubscribeExecutionRejectsEmptyID(t *testing.T) {
	bus := NewBus()
	if _, err := bus.SubscribeExecution("", 4); err == nil {
		t.Fatal("expected error for empty execution id")
	}
}

func TestBusCloseReleasesExecutionSubscriptions(t *testing.T) {
	bus := NewBus()
	exec := core.NewID("exec_")

	scoped, err := bus.SubscribeExecution(exec, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := bus.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := <-scoped.Events(); ok {
		t.Fatal("expected channel closed after bus close")
	}
	if _, err := bus.SubscribeExecution(exec, 4); err != ErrBusClosed {
		t.Fatalf("expected ErrBusClosed, got %v", err)
	}
	if err := bus.Publish(context.Background(), New(ExecutionStarted, exec, "", "", ExecutionStartedPayload{})); err != ErrBusClosed {
		t.Fatalf("expected ErrBusClosed, got %v", err)
	}
}

func TestBusCloseUnblocksPublishToFullSubscription(t *testing.T) {
	bus := NewBus()
	sub, err := bus.Subscribe(All, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := bus.Publish(context.Background(), New(ExecutionStarted, core.NewID("exec_"), "", "", ExecutionStartedPayload{})); err != nil {
		t.Fatal(err)
	}

	published := make(chan error, 1)
	go func() {
		published <- bus.Publish(context.Background(), New(ExecutionStarted, core.NewID("exec_"), "", "", ExecutionStartedPayload{}))
	}()
	select {
	case <-published:
		t.Fatal("second publish unexpectedly passed the full subscriber buffer")
	default:
	}

	closed := make(chan error, 1)
	go func() { closed <- bus.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close blocked behind a publisher waiting on a full subscriber")
	}
	select {
	case <-published:
	case <-time.After(time.Second):
		t.Fatal("blocked publisher was not released by Close")
	}
	// Closing a buffered channel preserves queued events. Drain the event
	// published before shutdown, then verify the channel reaches its closed state.
	for range sub.Events() {
	}
	if _, ok := <-sub.Events(); ok {
		t.Fatal("subscriber channel remained open after Close")
	}
}

func TestUnsubscribeUnblocksPublishToFullSubscription(t *testing.T) {
	bus := NewBus()
	sub, err := bus.Subscribe(All, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := bus.Publish(context.Background(), New(ExecutionStarted, core.NewID("exec_"), "", "", ExecutionStartedPayload{})); err != nil {
		t.Fatal(err)
	}
	published := make(chan error, 1)
	go func() {
		published <- bus.Publish(context.Background(), New(ExecutionStarted, core.NewID("exec_"), "", "", ExecutionStartedPayload{}))
	}()
	select {
	case <-published:
		t.Fatal("second publish unexpectedly passed the full subscriber buffer")
	default:
	}
	unsubscribed := make(chan error, 1)
	go func() { unsubscribed <- sub.Close() }()
	select {
	case err := <-unsubscribed:
		if err != nil {
			t.Fatalf("Unsubscribe: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Unsubscribe blocked behind a publisher waiting on a full subscriber")
	}
	select {
	case <-published:
	case <-time.After(time.Second):
		t.Fatal("blocked publisher was not released by Unsubscribe")
	}
}
