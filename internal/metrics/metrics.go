package metrics

import (
        "runtime"
        "sort"
        "sync"
        "sync/atomic"
        "time"
)

type Counters struct {
        TotalRequests atomic.Uint64
        Accepted      atomic.Uint64
        Dropped       atomic.Uint64
        TimedOut      atomic.Uint64
        Failed        atomic.Uint64
        RetryCount    atomic.Uint64

        latMu     sync.Mutex
        latencies []time.Duration
}

const latencyWindow = 2000

func (c *Counters) RecordLatency(d time.Duration) {
        c.latMu.Lock()
        defer c.latMu.Unlock()
        c.latencies = append(c.latencies, d)
        if len(c.latencies) > latencyWindow {
                c.latencies = c.latencies[len(c.latencies)-latencyWindow:]
        }
}

func (c *Counters) percentiles() (p50, p95 float64) {
        c.latMu.Lock()
        defer c.latMu.Unlock()
        if len(c.latencies) == 0 {
                return 0, 0
        }
        sorted := append([]time.Duration(nil), c.latencies...)
        sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
        idx := func(p float64) float64 {
                i := int(p * float64(len(sorted)-1))
                return float64(sorted[i].Microseconds()) / 1000.0
        }
        return idx(0.50), idx(0.95)
}

type QueueGauge func() (depth, capacity int)
type PoolGauge func() (inUse, capacity int, poolEnabled bool)

type Snapshot struct {
        UptimeSeconds float64 `json:"uptime_seconds"`

        QueueDepth    int `json:"queue_depth"`
        QueueCapacity int `json:"queue_capacity"`
        WorkerCount   int `json:"worker_count"`
        Goroutines    int `json:"goroutines"`

        UpstreamConnsOpenNow int    `json:"upstream_conns_open_now"`
        UpstreamConnsEver    uint64 `json:"upstream_conns_opened_ever"`
        PoolInUse            int    `json:"pool_in_use"`
        PoolCapacity         int    `json:"pool_capacity"`
        PoolEnabled          bool   `json:"pool_enabled"`

        TotalRequests uint64 `json:"total_requests"`
        Accepted      uint64 `json:"accepted"`
        Dropped       uint64 `json:"dropped"`
        TimedOut      uint64 `json:"timed_out"`
        Failed        uint64 `json:"failed"`
        RetryCount    uint64 `json:"retry_count"`

        P50Ms float64 `json:"p50_ms"`
        P95Ms float64 `json:"p95_ms"`
}

type Collector struct {
        Counters  *Counters
        Started   time.Time
        WorkerCnt int
        QueueG    QueueGauge
        PoolG     PoolGauge

        connsOpenNowFn func() int64
        connsEverFn    func() uint64
}

func New(workerCount int, queueG QueueGauge, poolG PoolGauge, connsOpenNowFn func() int64, connsEverFn func() uint64) *Collector {
        return &Collector{
                Counters:       &Counters{},
                Started:        time.Now(),
                WorkerCnt:      workerCount,
                QueueG:         queueG,
                PoolG:          poolG,
                connsOpenNowFn: connsOpenNowFn,
                connsEverFn:    connsEverFn,
        }
}

func (c *Collector) Snapshot() Snapshot {
        depth, cap := c.QueueG()
        poolInUse, poolCapacity, poolEnabled := c.PoolG()
        p50, p95 := c.Counters.percentiles()
        return Snapshot{
                UptimeSeconds:        time.Since(c.Started).Seconds(),
                QueueDepth:           depth,
                QueueCapacity:        cap,
                WorkerCount:          c.WorkerCnt,
                Goroutines:           runtime.NumGoroutine(),
                UpstreamConnsOpenNow: int(c.connsOpenNowFn()),
                UpstreamConnsEver:    c.connsEverFn(),
                PoolInUse:            poolInUse,
                PoolCapacity:         poolCapacity,
                PoolEnabled:          poolEnabled,
                TotalRequests:        c.Counters.TotalRequests.Load(),
                Accepted:             c.Counters.Accepted.Load(),
                Dropped:              c.Counters.Dropped.Load(),
                TimedOut:             c.Counters.TimedOut.Load(),
                Failed:               c.Counters.Failed.Load(),
                RetryCount:           c.Counters.RetryCount.Load(),
                P50Ms:                p50,
                P95Ms:                p95,
        }
}
