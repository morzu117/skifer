# Local Brain Notes

This repository uses `.gstack/`, `features/`, `adr/`, and `init.md` as the
versioned source material for project memory.

Preferred retrieval tools on this machine are `aid` (memory) and CodeGraph (code index),
when available:

```bash
aid mem search "<terms>" --scope skifer   # decisions, past attempts, lessons
aid mem get skifer/plan/<task>            # a phase page
codegraph explore "<question>"            # what the code does, who calls what
```

Runtime indices and caches are local-only and must not be committed:

- `.brain-runtime/`
- `.pip-cache/`
- `.codegraph/`

Use retrieval as advisory context only. Repository files, ADRs, roadmap plans,
and explicit human decisions remain the source of truth.
