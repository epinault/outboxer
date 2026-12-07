@AGENTS.md

# Claude Code notes

## Plugin setup

The repo does not set plugins. The maintainer enables the Elixir set per machine, in the untracked
`.claude/settings.local.json`:

```bash
claude plugin marketplace add georgeguimaraes/claude-code-elixir
for p in elixir-dev mix-format mix-credo mix-compile; do
  claude plugin install "$p@claude-code-elixir" --scope local
done
```

The workflow plugins the notes here refer to (`superpowers`, `code-review`) are per-user, not set by the repo:

```bash
claude plugin install superpowers@claude-plugins-official
claude plugin install code-review@claude-plugins-official
```

## Working here

- The substance is in `AGENTS.md`; keep this file thin.
- Durable project knowledge goes in `docs/` (see `docs/README.md`), committed to git.
- A hook formats Elixir files after each edit, so re-read a file before a second edit to the same
  region.
