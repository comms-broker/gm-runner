package engine

import "sync"

type admission struct {
	mu      sync.Mutex
	open    bool
	refused bool
}

func (a *admission) admit() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.open {
		a.refused = true
	}
	return a.open
}

func (a *admission) isOpen() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.open
}

func (a *admission) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.open = false
}

func (a *admission) openUp() (refused bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	refused, a.open, a.refused = a.refused, true, false
	return refused
}

func (a *admission) forget() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.refused = false
}
