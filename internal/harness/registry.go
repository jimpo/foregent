package harness

import "os/exec"

// DefaultRegistry returns adapters for every supported Harness currently on PATH.
func DefaultRegistry() map[string]Harness {
	candidates := []Harness{
		NewAgy("agy"),
		NewClaude("claude"),
		NewCodex("codex"),
		NewPi("pi"),
	}
	reg := make(map[string]Harness, len(candidates))
	for _, h := range candidates {
		if _, err := exec.LookPath(h.Name()); err == nil {
			reg[h.Name()] = h
		}
	}
	return reg
}
