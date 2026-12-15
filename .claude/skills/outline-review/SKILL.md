---
name: outline-review
description: Build an outline review of a change, a self-contained HTML page that diffs code outlines (signatures, type bodies, doc comments) before and after, with agent summaries at each level of a unit > module > item > body drill-down. Use when asked for an outline review, or for a human-readable review artifact of a commit range, branch, PR, or uncommitted work.
argument-hint: "[BASE..HEAD | COMMIT] [--worktree]"
---

# Outline review

A human reviews architecture, contracts, and data layout by reading how the
*outline* of the code changed, and drills into bodies only where they choose to.
This skill produces that review surface as one HTML page.

The pipeline has three steps. `outline_review.py` implements the mechanical
ones, and you write the summaries in between.

| Step | Who | Output |
| --- | --- | --- |
| `extract` | script | `review.json`: every view of the change as a tree of unit > file > item > member, each with before/after signature and doc, and a line diff at each leaf |
| summarize | you, with subagents | `summaries/*.json`, keyed by node hash |
| `render` | script | `review.html` |

Outlines come from tree-sitter, for Rust, Go, Python, and protobuf. Any other
file is a plain diff. Generated files carry line counts only.

## Run it

```bash
R=.claude/skills/outline-review/outline_review.py
OUT=target/outline-review/<short-name>

uv run $R extract <BASE..HEAD> --out $OUT --title "<a short name for the change>"
uv run $R worksheet $OUT    # writes $OUT/work/*.md
# ... write summaries (below) ...
uv run $R worksheet $OUT    # now writes only work/00-views.md
# ... write view summaries ...
uv run $R render $OUT       # writes $OUT/review.html
```

`extract` takes a `BASE..HEAD` range or a single commit. With no argument it
uses the merge-base with `master`. `--worktree` adds uncommitted changes as a
final step. A range produces one view of the whole range, plus one view per
commit, so the reader can step through the series.

## Write the summaries

`work/NN-<unit>.md` holds one `## key=<hash>` entry for each node which wants
a summary, children before parents. Hand each worksheet to a subagent, batching
small ones together, and have it write `summaries/NN-<unit>.json`:

```json
{ "2753ff93dec5": "One or two sentences.", "…": "…" }
```

Then re-run `worksheet` and write `summaries/00-views.json` yourself from
`work/00-views.md`, which by then lists every unit's summary.

A summary helps the reader decide whether to open the node, by telling them
what is beneath it that the outline doesn't already show.

- **Item**: what the body does, or how its behavior changed. Don't restate the
  signature. For a moved item, describe what changed since the original.
- **File**: what the module contributes to this change, and which of its items
  carry the weight versus which are mechanical fallout.
- **Unit**: how the unit's role, public surface, or dependencies changed, and
  which modules to read first.
- **View**: the intent of the change, the moves it makes in architecture,
  contracts, and data layout, and a reading order.

Keep an item to 1-2 sentences, a file to 1-3, a unit to 2-4, and a view to a
short paragraph. Describe; don't evaluate. Finding defects is the job of code
review, not of this page. Write plain prose with `backticks` around
identifiers, and no other markdown. Read the source where the worksheet's diff
isn't enough context.

Summaries are keyed by a hash of the node's before and after text. A node which
is identical in the range view and in a commit view is summarized once, and
after the author iterates only the nodes which changed want new summaries.

### Amending the outline

The outline is mechanical, and you may correct it where it misleads. Give an
entry a `patch` of node fields and a `why`, and the page marks the node as
amended and shows your reason:

```json
{ "9c1e0a44b7d2": {
    "summary": "…",
    "patch": { "status": "mov", "from": { "id": "crates/agent/src/old.rs::Thing" } },
    "why": "Renamed from `Thing`, which the extractor reported as a removal and an addition."
} }
```

## Notes come back as a prompt

The reader pins notes to units, modules, and items. The page's **Notes** button
turns them into a prompt, which they paste back to the authoring agent. Notes
live in the reader's browser, keyed by repository and range.

After acting on notes, regenerate into the same directory. Existing summaries
are reused, and `--prior` marks what changed since the reader last looked:

```bash
cp $OUT/review.json $OUT/prior.json
uv run $R extract <BASE..HEAD> --out $OUT --prior $OUT/prior.json
```

## Share it

`review.html` is self-contained: open it from disk, attach it, or host it
anywhere. To publish it as a Claude Artifact, render the body alone:

```bash
uv run $R render $OUT --fragment -o <scratch>/outline-review.html
```
