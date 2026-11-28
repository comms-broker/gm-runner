package config

import (
	"fmt"
	"strings"
)

type Problem struct {
	Variable string
	Reason   string
}

type Error struct {
	Problems []Problem
}

func (e *Error) Error() string {
	parts := make([]string, len(e.Problems))
	for i, p := range e.Problems {
		parts[i] = fmt.Sprintf("%s %s", p.Variable, p.Reason)
	}
	return "config: invalid environment: " + strings.Join(parts, "; ")
}

func (e *Error) Variables() []string {
	names := make([]string, len(e.Problems))
	for i, p := range e.Problems {
		names[i] = p.Variable
	}
	return names
}
