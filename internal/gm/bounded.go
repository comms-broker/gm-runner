package gm

import "sync"

type boundedMap[V any] struct {
	mu    sync.Mutex
	limit int
	items map[string]V
	order []string
}

func newBoundedMap[V any](limit int) *boundedMap[V] {
	return &boundedMap[V]{limit: limit, items: make(map[string]V)}
}

func (m *boundedMap[V]) get(k string) (V, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.items[k]
	return v, ok
}

func (m *boundedMap[V]) put(k string, v V) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.items[k]; !ok {
		m.order = append(m.order, k)
		for len(m.order) > m.limit {
			delete(m.items, m.order[0])
			m.order = m.order[1:]
		}
	}
	m.items[k] = v
}

func (m *boundedMap[V]) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.items = make(map[string]V)
	m.order = nil
}

func (m *boundedMap[V]) len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.items)
}
