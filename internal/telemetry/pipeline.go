package telemetry

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// ErrOverloaded is returned when a partition queue is full. Callers should
// shed or retry with backoff; it is never silently dropped.
var ErrOverloaded = errors.New("telemetry pipeline overloaded")

// Pipeline partitions events by stable service identity onto bounded queues,
// each drained by one worker. It is the in-process stand-in for the
// JetStream consumer described in the design: JetStream adds durable replay,
// and checkpoints will be committed before broker acknowledgement.
type Pipeline struct {
	agg      *Aggregator
	queues   []chan Event
	rejected atomic.Uint64
	wg       sync.WaitGroup
}

// NewPipeline creates partitions queues of depth queueDepth.
func NewPipeline(agg *Aggregator, partitions, queueDepth int) *Pipeline {
	if partitions < 1 {
		partitions = 1
	}
	p := &Pipeline{agg: agg, queues: make([]chan Event, partitions)}
	for i := range p.queues {
		p.queues[i] = make(chan Event, queueDepth)
	}
	return p
}

// Start launches workers. They exit when ctx is cancelled after draining.
func (p *Pipeline) Start(ctx context.Context) {
	for _, q := range p.queues {
		p.wg.Add(1)
		go func(q chan Event) {
			defer p.wg.Done()
			for {
				select {
				case e := <-q:
					_, _ = p.agg.Observe(e)
				case <-ctx.Done():
					for {
						select {
						case e := <-q:
							_, _ = p.agg.Observe(e)
						default:
							return
						}
					}
				}
			}
		}(q)
	}
}

// Wait blocks until all workers have exited.
func (p *Pipeline) Wait() { p.wg.Wait() }

// Submit validates and enqueues an event without blocking.
func (p *Pipeline) Submit(e Event) error {
	if err := e.Validate(); err != nil {
		return err
	}
	q := p.queues[hashString(e.Service)%uint64(len(p.queues))]
	select {
	case q <- e:
		return nil
	default:
		p.rejected.Add(1)
		return ErrOverloaded
	}
}

// Rejected is the number of events refused because a queue was full.
func (p *Pipeline) Rejected() uint64 { return p.rejected.Load() }

// QueueDepth is the total number of buffered events.
func (p *Pipeline) QueueDepth() int {
	n := 0
	for _, q := range p.queues {
		n += len(q)
	}
	return n
}
