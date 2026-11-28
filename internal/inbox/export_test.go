package inbox

func (w *Writer) Partial() int {
	w.turn <- struct{}{}
	defer func() { <-w.turn }()
	return len(w.partial)
}
