// Package job defines the shared Job type used across the queue, worker,
// store, and handler packages. It contains no logic — only the data.
package job

import "encoding/json"

type Status string
type Priority int

// Status represents where a job is in its lifecycle.
const (
	Pending   Status = "pending"
	Running   Status = "running"
	Completed Status = "completed"
	Failed    Status = "failed"
	Retrying  Status = "retrying"
	Dead      Status = "dead"
)

// Priority controls dequeue order. Higher values dequeue first, needs cheap numeric comparison.
const (
	Low    Priority = 0
	Normal Priority = 1
	High   Priority = 2
)

// Job is the single shared representation of a unit of work.
type Job struct {
	ID       string          `json:"id"`
	Type     string          `json:"type"`
	Payload  json.RawMessage `json:"payload"`
	Priority Priority        `json:"priority"`
	Status   Status          `json:"status"`

	Attempts    int `json:"attempts"`
	MaxAttempts int `json:"max_attempts"`

	CreatedAt  int64 `json:"created_at"`
	FinishedAt int64 `json:"finished_at,omitempty"`

	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`

	// assigns every job a unique increasing number when added to the queue,
	// Higher priority goes first; if priorities are equal, the job submitted first goes first.
	// time.Now() may return identical timestamps for concurrent jobs,
	// so seq is used to guarantee FIFO ordering.
	seq uint64
}

func (j *Job) SetSeq(seq uint64) {
	j.seq = seq
}

func (j *Job) Seq() uint64 {
	return j.seq
}
