package harness

// NewAgy returns a Harness adapting the Antigravity CLI (`agy`) via
// `agy acp --stdio --dangerously-skip-permissions`.
func NewAgy(binary string) *ACP {
	if binary == "" {
		binary = "agy"
	}
	return NewACP("agy", binary, []string{"acp", "--stdio", "--dangerously-skip-permissions"})
}
