package queue

import (
	"container/heap"
	"context"
	"errors"
	"github.com/stillnight88/task-queue/job"
	"sync"
)

var ErrQueueClosed = errors.New("queue: closed")

type heapSlice []*job.Job

func (h heapSlice) Len() int { return len(h) }

func (h heapSlice) Less(i, j int) bool {
	if h[i].Priority != h[j].Priority {
		return h[i].Priority > h[j].Priority // higher priority dequeues first
	}
	return h[i].Seq() < h[j].Seq() // FIFO within the same priority
}

func (h heapSlice) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *heapSlice) Push(x any) {
	*h = append(*h, x.(*job.Job))
}

func (h *heapSlice) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

// Queue is a thread-safe, priority-ordered job queue.
type Queue struct {
	mu     sync.Mutex
	heap   heapSlice
	seq    uint64 // next sequence number to assign
	signal chan struct{}
	closed bool
}

func New() *Queue {
	return &Queue{
		heap:   make(heapSlice, 0),
		signal: make(chan struct{}, 1),
	}
}

func (q *Queue) Enqueue(j *job.Job) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		panic("queue: Enqueue called on closed queue")
	}
	q.seq++
	j.SetSeq(q.seq)
	heap.Push(&q.heap, j)
	q.mu.Unlock()

	select {
	case q.signal <- struct{}{}:
	default:
	}
}

func (q *Queue) Dequeue(ctx context.Context) (*job.Job, error) {
	for {
		q.mu.Lock()
		if q.heap.Len() > 0 {
			j := heap.Pop(&q.heap).(*job.Job)
			q.mu.Unlock()
			return j, nil
		}
		closed := q.closed
		q.mu.Unlock()

		if closed {
			return nil, ErrQueueClosed
		}

		select {
		case <-q.signal:
			// Another waiter may have already taken the job,
			// so this doesn't guarantee an item is present — hence the loop.
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Len returns the current number of jobs waiting in the queue.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.heap.Len()
}

func (q *Queue) Close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()

	// Wake every currently-blocked Dequeue so it re-checks closed state.
	// A single buffered send only wakes one waiter, so close the
	// channel instead — closed channels broadcast to all receivers.
	close(q.signal)
}
