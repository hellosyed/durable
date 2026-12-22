package agentrun

import (
	"sync"

	"github.com/syedshariq-a/harness/agent"
	"github.com/syedshariq-a/harness/provider"
)

// events passes the events of one run to the observer, one at a time. A nil
// events drops them.
type events struct {
	runID    string
	observer func(Event)
	mu       sync.Mutex
}

func (e *events) live(ev agent.Event)     { e.send(ev, false) }
func (e *events) replayed(ev agent.Event) { e.send(ev, true) }

func (e *events) send(ev agent.Event, replayed bool) {
	if e == nil || e.observer == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.observer(Event{RunID: e.runID, Event: ev, Replayed: replayed})
}

// observedStream reports text on its way through.
type observedStream struct {
	provider.Stream

	events *events
}

func (s observedStream) Next() (provider.Event, error) {
	ev, err := s.Stream.Next()
	if text, ok := ev.(provider.TextDelta); ok && err == nil {
		s.events.live(agent.TextDelta(text))
	}
	return ev, err
}
