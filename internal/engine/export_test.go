package engine

func (e *Engine) Flush() { e.call(func() {}) }
