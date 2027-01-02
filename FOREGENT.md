# Foregent Repo Instructions

## Go Tooling & `prek` Hooks (`nix develop`)

On Foregent Worker devboxes, `go` and `gofmt` are not on the default `PATH`; they are provided by the Nix dev shell in `flake.nix`. Because `prek.toml` runs `gofmt` and `go vet` as pre-commit hooks on `.go` changes, running plain `git commit` (as well as `go test`, `go vet`, or `go build`) fails outside the dev shell.

When `go` / `gofmt` are not on `PATH`, run Go commands and `git commit` via `nix develop -c`:

```bash
nix develop -c go test -race -count=1 ./...
nix develop -c go vet ./...
nix develop -c go vet -tags=contract ./...
nix develop -c go build -o bin/foregent ./cmd/foregent
nix develop -c git commit -m "..."
```
