package queue

import (
	"context"
	"testing"
	"time"

	"github.com/stillnight88/task-queue/job"
)

func newTestJob(id string, p job.Priority) *job.Job {
	return &job.Job{ID: id, Type: "test", Priority: p}
}

// TestDequeueOrder verifies that jobs dequeue strictly by priority
// (High > Normal > Low), and that jobs of equal priority preserve
// their original enqueue order (FIFO tie-break via seq).
func TestDequeueOrder(t *testing.T) {
	q := New()

	// Enqueue order: Normal, High(a), Low, High(b), Normal
	// Expected dequeue order: High(a), High(b), Normal(1st), Normal(2nd), Low
	q.Enqueue(newTestJob("normal-1", job.Normal))
	q.Enqueue(newTestJob("high-a", job.High))
	q.Enqueue(newTestJob("low-1", job.Low))
	q.Enqueue(newTestJob("high-b", job.High))
	q.Enqueue(newTestJob("normal-2", job.Normal))

	want := []string{"high-a", "high-b", "normal-1", "normal-2", "low-1"}

	ctx := context.Background()
	for i, id := range want {
		got, err := q.Dequeue(ctx)
		if err != nil {
			t.Fatalf("dequeue %d: unexpected error: %v", i, err)
		}
		if got.ID != id {
			t.Errorf("dequeue %d: got %q, want %q", i, got.ID, id)
		}
	}
}

// TestDequeueBlocksThenReceives verifies Dequeue blocks on an empty
// queue and returns the job as soon as one is enqueued, rather than
// busy-waiting or missing the wakeup.
func TestDequeueBlocksThenReceives(t *testing.T) {
	q := New()
	ctx := context.Background()

	resultCh := make(chan *job.Job, 1)
	errCh := make(chan error, 1)

	go func() {
		j, err := q.Dequeue(ctx)
		if err != nil {
			errCh <- err
			return
		}
		resultCh <- j
	}()

	// Give the goroutine a moment to actually block in Dequeue before
	// we enqueue. Not strictly deterministic, but generous enough to
	// catch the common "missed wakeup" bug.
	time.Sleep(50 * time.Millisecond)
	q.Enqueue(newTestJob("late-arrival", job.Normal))

	select {
	case j := <-resultCh:
		if j.ID != "late-arrival" {
			t.Errorf("got job %q, want %q", j.ID, "late-arrival")
		}
	case err := <-errCh:
		t.Fatalf("unexpected error: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("Dequeue did not return within 2s of Enqueue — missed wakeup?")
	}
}

// TestDequeueRespectsContextCancellation verifies Dequeue returns
// promptly with ctx.Err() when the context is cancelled, rather than
// hanging on an empty queue.
func TestDequeueRespectsContextCancellation(t *testing.T) {
	q := New()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := q.Dequeue(ctx)
	elapsed := time.Since(start)

	if err != context.DeadlineExceeded {
		t.Errorf("got err %v, want context.DeadlineExceeded", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("Dequeue took %v to respect cancellation, want ~50ms", elapsed)
	}
}

// TestCloseUnblocksWaitingDequeue verifies that closing the queue wakes
// any goroutine blocked in Dequeue on an empty queue.
func TestCloseUnblocksWaitingDequeue(t *testing.T) {
	q := New()
	ctx := context.Background()

	errCh := make(chan error, 1)
	go func() {
		_, err := q.Dequeue(ctx)
		errCh <- err
	}()

	time.Sleep(50 * time.Millisecond)
	q.Close()

	select {
	case err := <-errCh:
		if err != ErrQueueClosed {
			t.Errorf("got err %v, want ErrQueueClosed", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Dequeue did not unblock within 1s of Close")
	}
}