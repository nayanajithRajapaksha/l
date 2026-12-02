package handler

import (
        "context"
        "errors"
        "sync"
        "time"

        "github.com/torchlabs/intern-assessment/request-service/internal/metrics"
        "github.com/torchlabs/intern-assessment/request-service/internal/pool"
        "github.com/torchlabs/intern-assessment/request-service/internal/queue"
        "github.com/torchlabs/intern-assessment/request-service/internal/upstream"
)

type Config struct {
        SlotCap       int
        Lanes         int
        Reuse         bool
        ReuseCap      int
        Attempts      int
        Cooldown      int
        StrictRelease bool
        Deadline      time.Duration
}

type Service struct {
        opts   Config
        intake *queue.Queue
        link   *pool.Pool
        gauge  *metrics.Collector
        done   chan struct{}

        closeOnce sync.Once
        workers sync.WaitGroup

}

func New(opts Config) *Service {

        workerCount := 24

        queueCapacity := opts.SlotCap * 32
        if queueCapacity < workerCount {
           queueCapacity = workerCount
           }
        s := &Service{
           opts: opts, intake: queue.New(queueCapacity), done: make(chan struct{}),
           }

        s.link = pool.New(24)

        s.gauge = metrics.New(
                workerCount,
                func() (int, int) { return s.intake.Depth(), s.intake.Capacity() },
                func() (int, int, bool) {
                        if s.link == nil {
                                return 0, 0, false
                        }
                        return s.link.Active(), s.link.Limit(), true
                },
                upstream.LiveLinks,
                upstream.TotalLinks.Load,
        )
        for i := 0; i < workerCount; i++ {
        s.workers.Add(1)
        go func() {
                defer s.workers.Done()
                s.worker()
           }()
        }
        return s
}

func (s *Service) Metrics() metrics.Snapshot { return s.gauge.Snapshot() }

func (s *Service) Submit(ctx context.Context, id, payload string) (output string, dropped bool, err error) {
        s.gauge.Counters.TotalRequests.Add(1)
     if ctx.Err() != nil {
        s.gauge.Counters.TimedOut.Add(1)
        return "", false, ctx.Err()
     }
        job := queue.Job{ID: id, Payload: payload,Ctx: ctx, Done: make(chan queue.Result, 1)}
        if !s.intake.Enqueue(ctx, job) {
                if ctx.Err() != nil {
                    s.gauge.Counters.TimedOut.Add(1)
                    return "", false, ctx.Err()
                    }
                s.gauge.Counters.Dropped.Add(1)
                return "", true, errors.New("queue full")
        }
        s.gauge.Counters.Accepted.Add(1)
        select {
        case res := <-job.Done:
                if res.Err != nil {
                        return "", false, res.Err
                }
                return res.Output, false, nil
        case <-ctx.Done():
                s.gauge.Counters.TimedOut.Add(1)
                return "", false, ctx.Err()
        }
}

func (s *Service) worker() {
        for {
                select {
                case job := <-s.intake.Dequeue():
                        if job.Ctx == nil || job.Ctx.Err() != nil {
                          continue
                        }
                        start := time.Now()
                        out, err := s.process(job.Ctx, job.ID, job.Payload)
                        s.gauge.Counters.RecordLatency(time.Since(start))
                        if err != nil {
                                s.gauge.Counters.Failed.Add(1)
                        }
                        select {
                        case job.Done <- queue.Result{Output: out, Err: err}:
                        default:
                        }
                case <-s.done:
                        return
                }
        }
}

func (s *Service) getConn(ctx context.Context) (*upstream.Conn, error) {
        if s.link != nil {
                return s.link.Get(ctx)
        }
        return upstream.Dial(ctx)
}

func (s *Service) releaseConn(c *upstream.Conn) {
        if s.link != nil {
                s.link.Put(c)
                return
        }
        upstream.Release(c)
}

func (s *Service) process(parentCtx context.Context, id, payload string) (string, error) {
        ctx, cancel := context.WithTimeout(parentCtx, s.opts.Deadline)
        defer cancel()

        var lastErr error
        for attempt := 0; attempt <= s.opts.Attempts; attempt++ {
                conn, err := s.getConn(ctx)
                if err != nil {
                        return "", err
                }
                out, callErr := conn.Call(ctx, id, payload)
                s.releaseConn(conn)

                 if callErr == nil {
                        return out, nil
                }

                lastErr = callErr
                if ctx.Err() != nil {
                    return "", ctx.Err()
                }

                if errors.Is(callErr, upstream.ErrUpstreamBusy) {
                        return "", callErr
                        }

                willRetry := attempt < s.opts.Attempts

                if !willRetry {
                        break
                }
                s.gauge.Counters.RetryCount.Add(1)
                if s.opts.Cooldown > 0 {
                   select {
                        case <-ctx.Done():
                                return "", ctx.Err()
                        case <-time.After(time.Duration(s.opts.Cooldown) * time.Millisecond):
                        }
                }

        }
        return "", lastErr
}

func (s *Service) Close() {
      s.closeOnce.Do(func() {
             close(s.done)
              })
         s.workers.Wait()
      }