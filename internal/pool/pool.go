package pool

import (
        "context"

        "github.com/torchlabs/intern-assessment/request-service/internal/upstream"
)

type Pool struct {
        gate  chan struct{}
        spare chan *upstream.Conn
}

func New(size int) *Pool {
        return &Pool{
                gate:  make(chan struct{}, size),
                spare: make(chan *upstream.Conn, size),
        }
}

func (p *Pool) Get(ctx context.Context) (*upstream.Conn, error) {
        select {
        case p.gate <- struct{}{}:
        case <-ctx.Done():
                return nil, ctx.Err()
        }
        select {
        case c := <-p.spare:
                return c, nil
        default:
                c, err := upstream.Dial(ctx)
                if err != nil {
                        <-p.gate
                        return nil, err
                }
                return c, nil
        }
}

func (p *Pool) Put(c *upstream.Conn) {
        select {
        case p.spare <- c:
        default:
                upstream.Release(c)
        }
        <-p.gate
}

func (p *Pool) Active() int { return len(p.gate) }
func (p *Pool) Limit() int  { return cap(p.gate) }