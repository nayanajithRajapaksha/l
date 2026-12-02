package upstream

import (
        "context"
        "errors"
        "hash/fnv"
        "math"
        "sync/atomic"
        "time"
)

var ErrUpstreamBusy = errors.New("upstream: busy, try again")

type Conn struct {
        id     uint64
        opened time.Time
        closed atomic.Bool
}

func (c *Conn) Close() { c.closed.Store(true) }

var connSeq atomic.Uint64
var TotalLinks atomic.Uint64
var liveLinks atomic.Int64

func LiveLinks() int64 { return liveLinks.Load() }

const dialCost = 2 * time.Millisecond

func Dial(ctx context.Context) (*Conn, error) {
        select {
        case <-time.After(dialCost):
        case <-ctx.Done():
                return nil, ctx.Err()
        }
        c := &Conn{id: connSeq.Add(1), opened: time.Now()}
        TotalLinks.Add(1)
        liveLinks.Add(1)
        return c, nil
}

func Release(c *Conn) {
        if c.closed.CompareAndSwap(false, true) {
                liveLinks.Add(-1)
        }
}

const (
        baseLatencyMin = 10 * time.Millisecond
        baseLatencyMax = 50 * time.Millisecond
        slowFraction   = 0.03
        slowExtra      = 400 * time.Millisecond
        errorFraction  = 0.02
)

func idFraction(id, salt string) float64 {
        h := fnv.New32a()
        _, _ = h.Write([]byte(salt))
        _, _ = h.Write([]byte(id))
        return float64(h.Sum32()) / float64(math.MaxUint32)
}

func (c *Conn) Call(ctx context.Context, id, payload string) (string, error) {
        h := fnv.New32a()
        _, _ = h.Write([]byte(id))
        detJitter := time.Duration(h.Sum32()%uint32(baseLatencyMax-baseLatencyMin)) + baseLatencyMin

        lat := detJitter
        if idFraction(id, "slow") < slowFraction {
                lat += slowExtra
        }

        select {
        case <-time.After(lat):
        case <-ctx.Done():
                return "", ctx.Err()
        }

        if idFraction(id, "error") < errorFraction {
                return "", ErrUpstreamBusy
        }
        return "processed:" + id + ":" + payload, nil
}