package inbox

func (w *Writer) Partial() int {
	w.turn <- struct{}{}
	defer func() { <-w.turn }()
	return w.partial.len()
}

func (w *Writer) Memory() (edits, aliases int) {
	w.turn <- struct{}{}
	defer func() { <-w.turn }()
	return w.edits.len(), w.aliases.len()
}
