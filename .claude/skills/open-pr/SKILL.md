---
name: open-pr
description: This repo's rules for branches, commits, CI checks and PR descriptions. Use whenever the user wants to commit changes, push a branch, open or update a pull request, write a PR body, or open a stack of PRs. Claude should autonomously generate commit messages and branch names without asking the user.
---

# Open a PR

These are the team's rules for a PR in this repo. They apply to a single PR and to every PR in a stack.

**Stacks:** use GitHub's native stacks (`gh stack`), not Graphite (`gt`). GitHub's own `gh-stack` skill covers the commands. Where it differs from this skill on branch names, staging, commits or PR bodies, follow this skill. If the skill or the extension is missing, ask the user to run:

```bash
gh extension install github/gh-stack
gh skill install github/gh-stack gh-stack --agent claude-code --scope user
```

Two commands reach further than they look:

- `gh stack sync` force-pushes every branch in the stack. To update without a push, use `gh stack rebase`.
- `gh stack merge --yes` without a PR number merges the whole stack. Merge only when the user asks, and always give the PR number.

---

## Workflow

Run these steps in order.

### 1. Detect author prefix

Branch names use `<author>__<short-description>` — double underscore, kebab-case description, 3–5 words max (e.g. `mo__fix-snapshot-generation`).

**Detect prefix from existing branches, NOT from `git config user.name`.** The real name often has no obvious mapping to the established prefix (e.g. "Mo Li" → `mo`, not `moli`). Past sessions created stuck stacks by skipping this step.

1. Run `git branch -a | head -50` and read the prefix off this author's own existing branches (substring before `__`).
2. Match by author identity, not string similarity. If `mo__decarb-…` exists alongside `user.name = "Mo Li"`, the prefix is `mo` — do not invent `moli`, `mo-li`, or `mo/`.
3. Only if the author has no existing branches, fall back to `git config user.name` (shortest plausible token, lowercased).
4. Separator is always `__`. A `/` separator is a signal that the prefix was fabricated.

Cache the verified prefix for the rest of the session.

### 2. Stage files explicitly

**Never use `git add -A`, `git commit -a` or `gh stack add -Am`** — they can sweep in plan/scratch markdown files (`*_plan.md`, `plan_*.md`) and other working docs that must not be pushed. Stage by name:

```bash
git add <file1> <file2> ...
```

Review the staged list with `git status` before continuing.

### 3. Commit

Use [Conventional Commits](https://www.conventionalcommits.org/) — derive type and scope from context. Subject under 72 chars, no trailing period. The subject is also the PR title. In a stack, keep one commit per branch until the PR is open, or `gh stack submit` makes the title from the branch name.

Examples: `feat(cache): add Redis caching layer`, `fix(snapshots): correct generation logic for edge cases`, `refactor(auth): simplify middleware token validation`.

### 4. Run CI checks

Reproduce every `.github/workflows/ci.yml` job locally before submitting. If any check fails, fix → `git commit --amend` → re-run. In a stack, check each branch that you changed, because CI runs on every PR.

```bash
uv run black --check .     # format
uv run ruff check .        # lint
uv run mypy bedrock        # typecheck
uv run pytest              # unit tests
```

Repo-wide, not changed-files-only — that is what CI runs, and a scoped `mypy` can miss breakage in an importing module. Integration tests (`uv run pytest -v -m eeio_integration`) hit GCS and run in a separate workflow; run them when the change touches the model pipeline, snapshots, or IO.

Do not push code that fails any of these.

### 5. Open the PR

Open PRs as ready for review unless the user asks for a draft.

- **Single PR:** `git push -u origin HEAD`, then `gh pr create --base <trunk> --title "<commit subject>" --body-file <file>`, with the body from step 6.
- **Stack:** `gh stack submit --auto --open`, then patch each new PR's body (step 6). `--open` also marks existing drafts in the stack as ready, so leave it out if one must stay a draft.

The trunk is `main` unless the user names another branch (for example `nowcast`).

### 6. Write the PR body

Draft the body against the template below and verify the length budget. For a PR that is already open, patch it on:

```bash
BODY_FILE="$TMPDIR/pr-body.md"
cat > "$BODY_FILE" <<'EOF'
<the filled template>
EOF
sed '/^<details>/,$d' "$BODY_FILE" | wc -w   # must be <= 150; over budget means cut, not reword
gh pr edit <PR#> --body-file "$BODY_FILE"
```

`gh` is already authenticated for this repo, so no token plumbing is needed. Write the body to a file rather than passing `--body` inline — the template's backticks and `<details>` block do not survive shell quoting.

#### Template

```markdown
cc:
Closes:

**Stack:** step <n> of <N> — <stack goal, 8 words max> (<prev> → this → <next>)
**Plan:** <link to the plan / ladder doc>

## What changed? Why?

<2–3 sentences, present tense. Mechanism, not archaeology. Backticks for paths, identifiers, flags.>

## Impact

<Exactly 1 sentence on this repo's blast-radius axis: which configs' emission factors move.>

## Review focus

- <Up to 3 bullets, 1 line each: what to check, and what is verbatim or mechanical and safe to skim.>

## Testing

<Exactly 1 sentence: suites plus lint/type. Don't invent tests.>

## Heads-up

<1–2 lines: stale cache, rerun order, sequencing.>

<details>
<summary>Evidence</summary>

<Before/after values, per-sector N/D deltas, tables, logs. Uncapped.>

</details>
```

#### Which sections to include

Always: `What changed? Why?`, `Impact`, `Testing`. The rest are gated — omit the heading entirely rather than writing "none":

| Section        | Include only if                                   |
| -------------- | ------------------------------------------------- |
| `**Stack:**`   | the stack holds more than one PR                  |
| `**Plan:**`    | a plan or ladder doc for this work exists in-repo |
| `Review focus` | something non-obvious needs a human's eyes        |
| `Heads-up`     | a human must _do_ something before or after merge |
| `Evidence`     | there are real numbers to show                    |

`cc:` stays blank unless the user names someone; `Closes:` unless an issue # is known.

`Impact` is the one repo-specific slot: here it names which configs' emission factors move and whether the snapshot default shifts. Two worked examples:

> Moves N and D under `2025_usa_cornerstone_v0_3`; `full_model` and `.SNAPSHOT_KEY` untouched.

> No output change — refactor only, no config or snapshot touched.

Another repo swaps that sentence for its own axis; the skeleton doesn't change.

#### Length

Caps are in sentences because sentences are countable: 2–3 for `What changed? Why?`, exactly 1 for `Impact` and `Testing`, at most 3 one-line bullets for `Review focus`, 1–2 lines for `Heads-up`.

Everything above `<details>` must total **≤150 words** — run the `wc -w` line above before patching (it anchors on `^<details>`, so an inline mention of the tag in prose doesn't truncate the count). Over budget, move detail into the fold; the fold is uncapped, so cutting is lossless. Don't reword to squeeze under.

#### Rules

- **Write for the reviewer's decision, not the author's discovery.** Say what to check and what's a verbatim copy worth skimming. Why the old code was wrong belongs in a code comment or the plan doc — link it, don't retell it.
- **No `## Also in this PR`.** Unrelated work is either one `Review focus` bullet or a sign the PR should split.
- **Evidence is numbers, not narration.** Test counts and lint status compress to one line; before/after values go in the fold.
- **No dated correction notes** and no "what changed since review" sections — the body states current truth.
