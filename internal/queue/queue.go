package queue

import "context"

type Job struct {
        ID      string
        Payload string
        Ctx context.Context
        Done    chan Result
}

type Result struct {
        Output string
        Err    error
}

type Queue struct {
        items chan Job
        limit int
}

func New(capacity int) *Queue {
        return &Queue{items: make(chan Job, capacity), limit: capacity}
}

func (q *Queue) Enqueue(ctx context.Context, j Job) bool {
        select {
        case q.items <- j:
                return true
        case <-ctx.Done():
                return false
        }
}

func (q *Queue) Dequeue() <-chan Job { return q.items }

func (q *Queue) Depth() int    { return len(q.items) }
func (q *Queue) Capacity() int { return q.limit }