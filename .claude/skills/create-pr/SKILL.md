---
name: create-pr
description: "Open a pull request for the current branch, writing the title and description from the work actually done in this session rather than reconstructing it from the diff, then stay with it until the review and the checks are in and act on what the review found. Use for \"create a PR\", \"open a PR\", \"ship it\", or after committing a finished unit of work."
argument-hint: "[target-branch] [review]"
metadata:
  lane: build
---

Create a GitHub pull request for the current branch, writing the title and description from the actual work done in this session — not reconstructed from the diff.

## Why this skill exists

The previous flow outsourced PR-description authoring to a GitHub Action that only saw the diff and commit messages. It could not know _why_ the changes were made, so it frequently described things that weren't true. Those inaccurate descriptions then fed `@claude` reviews, compounding the bad information. This skill fixes that at the root: **you author the description here, where the full context of what was done and why is available.**

This is a Python backend service (FastAPI + LadybugDB graphs, managed with `uv` and `just`). Ground every description in the actual code that changed, and stay mindful of multi-tenancy (graph operations scoped to `graph_id`).

**This repository is public.** The PR title and body are world-readable the moment they're pushed — routinely *before* the change is deployed, since deploys are manual. Treat the description as a publication, not a work note.

## Instructions

### 1. Preflight

Run these checks before touching anything:

```bash
# Current and target branches
CURRENT=$(git branch --show-current)
TARGET=${1:-main}            # override target via the first argument
```

- **Never PR from the default branch.** If `CURRENT` is `main` (or `master`/`staging`), stop and tell the user to switch to a feature branch first.
- **Source ≠ target.** If `CURRENT == TARGET`, stop.
- **Uncommitted changes.** Run `git status --porcelain`. If there are uncommitted/staged changes, surface them and ask whether to commit them (respecting the repo's commit rules — never on `main`, stage files by name, no `git add -A`) or proceed without them. The PR description must reflect committed state.
- **Existing PR.** Check `gh pr list --head "$CURRENT" --base "$TARGET" --json url,number`. If a PR already exists, do **not** create a duplicate — offer to update its title/body with `gh pr edit` instead.
- **Security fixes — check deployment first.** A security-fix commit discloses the bug through its diff the moment it's pushed. If this branch carries one, check whether the vulnerable code is still live in production (`git show <prod-tag>:<file>` against the fix) and tell the user, so they can sequence the deploy with — or ahead of — the public push rather than opening a window.
- **Push the branch.** `gh pr create` requires the branch on the remote. Ensure it's pushed: `git push -u origin "$CURRENT"` (the user invoking `/create-pr` is the explicit, in-the-moment request that authorizes pushing _this feature branch_ — this is the one push allowed without a separate ask; never push `main`).

### 2. Gather the real change context

This is the whole point — ground the description in what actually happened:

- **Primary source: this session.** Use what was actually changed and why from the conversation context. This is the information the old GHA workflow never had.
- **Corroborate against the branch:**
  ```bash
  git log --oneline "$TARGET".."$CURRENT"     # commits on this branch
  git diff --stat "$TARGET"..."$CURRENT"      # files + churn
  git diff "$TARGET"..."$CURRENT"             # full diff — read it, don't guess
  ```
- **Hard rule — no confabulation.** Every claim in the description must be supported by the diff. If you didn't touch an endpoint, don't write "API changes." If a behavior isn't in the diff, don't mention it. When the session context and the diff disagree, the diff wins and you investigate the discrepancy.

### 3. Compose the PR

- **Type** — derive from the branch prefix (`feature/` → feat, `bugfix/`/`fix/` → fix, `hotfix/` → fix, `chore/` → chore, `refactor/` → refactor, `release/` → release). Default to `feat` if unprefixed.
- **Title** — concise (~50–72 chars), conventional-commit style, e.g. `feat(graph): scope materialize to graph_id`. Match the style in `git log`.
- **Body** — markdown. **Match the headings in `.github/PULL_REQUEST_TEMPLATE.md`**, because `--body-file` bypasses template prefill entirely and a hand-written body silently drops whatever sections it omits:
  - **Summary** — 1–3 sentences: what this PR does and why.
  - **Changes** — bullets grouped by area/module/file, describing real edits. Call out anything reviewers should look at closely.
  - **Breaking Changes** — "None" if there are none, and say so explicitly rather than omitting the section. See the SDK contract below; this is where it goes.
  - **Testing** — state truthfully what was run. The repo gate is `just test-all`; `just test-code` is the code-quality half without the ~6-minute test run. The justfile holds the stage list — don't restate it here, since the copy that is not the recipe is the one that goes stale. If you ran any of these this session, say which and give the result. The test portion needs a local env and is often not runnable in-session — if you couldn't run it, say so plainly. If nothing was run, say "Not run" — never claim passing tests that weren't executed.

  - **Certification** — reproduce the template's checkbox verbatim and tick it: `- [x] I have the right to submit this work under the Apache 2.0 license, and do so. Where any part of it is owned by my employer, I have their permission.` Because `--body-file` bypasses prefill, omitting this section silently drops a required provenance assertion.

  The template has no Related Issues section — put `Closes #123` / `Fixes #456` as the last line of the Summary. GitHub links it from anywhere in the body.

- **SDK contract.** `robosystems-python-client` and `robosystems-typescript-client` are post-1.0 semver contracts with external integrators, on a **two-tier** rule. Changes reaching the **stable tier** — the SDK facades, or the symbols `robosystems-integration-template` imports for its emit path — propagate as a **client major**: call those out under Breaking Changes and say so explicitly in the body, so the regen lands as a coordinated major with deprecation notes rather than silent drift. Changes to the **generated tier** (everything else the OpenAPI spec produces) ride a client minor; note the removal so it reaches the release notes, but don't file it under Breaking Changes. Removing surface that never worked skips deprecation entirely — record the three facts that justify it: it never functioned, no consumer exists, and removal changes only symbol resolution. Additive changes are free; note them as an SDK regen opportunity.

- **Security-fix disclosure.** If the PR fixes a security issue, the prose is often *more* actionable than the diff — keep it terse and non-actionable. Describe the area hardened, never the mechanism: "harden write-path authorization on the query surface", not the how. **No** exploit mechanics, attack scenarios, affected-endpoint enumerations, payloads/regexes, or "previously protected only by X" tells. Detailed root cause and any PoC go in the private design vault under `specs/`, referenced **by filename only** — never pasted into the PR. For coordinated disclosure use a private GitHub Security Advisory, never a public issue.
- **Attribution** — end the body with the standard footer, after Certification: `🤖 Generated with [Claude Code](https://claude.com/claude-code)`. Do **not** add a `Co-Authored-By` trailer to commits (per the repo's commit conventions).

### 4. Create the PR

Write the body to a temp file to avoid shell-escaping problems, then:

```bash
gh pr create \
  --base "$TARGET" \
  --head "$CURRENT" \
  --title "<title>" \
  --body-file /tmp/pr-body.md
```

Print the resulting PR URL.

### 5. The Claude review — requested by the workflow, not by you

Every pull request that changes code gets a `@claude` review. This is a change-management control, not a convenience: this is a single-maintainer repository where GitHub forbids self-approval, so an automated second reader on every code change is the compensating control that stands in for independent human review.

**Do not post the review request yourself.** The test workflow's `change-classification` job runs on every pull request, whoever opened it, and does this deterministically:

- It records the change class on the PR: `change:standard` for dependency bumps, manifests and lockfiles, documentation and release notes (test gate only, no review); `change:normal` for anything that touches platform or application code.
- For a normal change it posts `@claude please review this PR` **once**, if no such request exists, and waits for the review before the job passes.

Posting the request here as well would trigger a second review of the same change, which doubles the cost for nothing. After creating the PR, confirm the job ran and applied a label, then go on to §6. Post the request by hand only if the job is absent in the repository you are in (the rollout is per repository) or it failed before requesting.

Two things this is **not**:

- **Not an approval.** The review posts as a comment from `claude[bot]`, not as an approving review, and it must stay that way. An unconditional bot approval on every PR is a rubber stamp, and it would be worse evidence than the documented exception it replaced. The reviewer's job is to find problems, not to sign off.
- **Not a substitute for `/pr-review`.** That skill runs locally with full session context and is the deeper pass. This is the standing automatic one.

If the review workflow does not fire (it is gated to `OWNER`/`MEMBER`/`COLLABORATOR` authors, so fork PRs are excluded by design and get a maintainer's own review), say so in the output rather than silently moving on.

**One expected exception — a PR that edits `.github/workflows/claude.yml` will not be reviewed.** `claude-code-action` refuses to run whenever the workflow file on the PR branch differs from the version on the default branch. That is an anti-tampering guard: without it, a pull request could rewrite the reviewer to exfiltrate secrets. The run still completes green and posts nothing, logging `Workflow validation failed... your workflow will begin working once you merge your PR`.

This is normal, not a fault. Do not report it as a broken review, and do not go hunting for a misconfiguration — check whether the PR touches `claude.yml` first. It also means a change to the review workflow itself can never be validated by its own PR; it has to be merged and then exercised by the next unrelated PR.

### 6. Stay with the PR — the review, the fixes, then the checks

Opening the pull request is not the end of the job. Reading the review, acting on it and watching the checks is the same work every time, so do it every time, in the same turn, without being asked.

1. **Read the change class, then wait for the review and nothing else.** Not every pull request gets a review. Read the label first (`gh pr view <n> --json labels`): on `change:standard` none is coming, so say so and go straight to step 4. On `change:normal` the review is posted a minute or two after the PR opens, long before the tests finish. **Wait for the review itself, not for the checks**: poll for the finished comment, and do not run `gh pr checks --watch` yet. Watching every check at this point means sitting through a full test run, then pushing a fix and sitting through it again.

   ```bash
   for i in $(seq 1 24); do
     gh pr view <n> --json comments \
       --jq '[.comments[] | select(.author.login=="claude") | .body] | last // ""' \
       | grep -q "Claude finished" && break
     sleep 15
   done
   ```

   The comment exists as a placeholder while the review runs, so wait for "Claude finished", not for the comment. Then read it (`gh pr view <n> --json comments`) and any inline comments (`gh api repos/<owner>/<repo>/pulls/<n>/comments`). If no finished review has arrived after six minutes, read the `change-classification` job's log, say what it shows, and go on.
2. **Judge each finding against the code.** The reviewer saw the diff and nothing else, and it says so when it did not run the tests. Read the code or run something before agreeing or disagreeing. Each finding ends one of four ways:
   - **Right, and this PR's to fix** — a bug, a missing test for behaviour the PR changes, a claim in the description that is not true, a nit that costs a line. Fix it.
   - **A question, or "confirm that…"** — check it and keep the answer for the report.
   - **Wrong, or already handled** — one line saying why, with the file or the check that shows it.
   - **Right, but outside this PR** — name it as a follow-up. Do not widen the PR, and do not open an issue unasked.

   A finding that would change the design or the public API surface, or that needs a decision, goes to the user as a question before any fix.
3. **Push the fixes — all of them in one push, before watching anything.** A push restarts the checks, so every finding that is this PR's to fix goes into one commit and one push.
   - Check the PR is still open first (`gh pr view <n> --json state`). A merged PR means the fix is a new branch, never a push to the old one.
   - Run the gate for what changed — the module's tests at least, `just test-all` when the fix is more than a line or two — then commit on the branch with files staged by name, and push.
   - If the fix makes the description untrue, update it with `gh pr edit`.
   - Do not ask for a second review. The workflow asks once per pull request; a second request is a second review of the same change.
   - Do not answer the review on the PR unless asked, and never edit or delete the review comment: it is the change-management record.
   - **On a security fix**, read the review for mechanics the description deliberately withheld. If it spells them out, tell the user at once; hiding the comment is their call.
4. **Now watch the checks, once, on the final commit.** Only after the review is read and its fixes are pushed (or it asked for none, or none was due): `gh pr checks <n> --watch --interval 30`, with a 10-minute timeout on the call; run it again if it times out. Read the result itself rather than a piped tail of it.
   - A check this PR broke: read the log (`gh run view <run> --log-failed`), fix it, push, and watch again.
   - A check this PR did not break — a flaky job, a runner fault: say so with the evidence, and rerun it once at most.
5. **Never merge.** The maintainer merges. Hand back the link once the review is read and the checks are green, or as soon as something needs a person.

## Output

After the review and the checks are in, report:

1. The PR URL.
2. A one-line summary of the title.
3. Target ← source branches.
4. The change class the workflow applied (`change:standard` or `change:normal`) — or, if the job did not run, why.
5. For a normal change, the review's verdict in one line (for a standard change, that no review was due), and each finding with what became of it: fixed (with the commit), checked (with the answer), left (with the reason), or named as a follow-up.
6. The final state of the checks, and for any that is not green, why.
7. What is left for the maintainer: the merge, any deploy sequencing, and the follow-ups.

## Arguments

`$ARGUMENTS` may contain:

- A target branch (default `main`).
- Freeform guidance on what to emphasize in the description.

`review` / `--review` is accepted and ignored — the review is requested by the workflow (§5).

$ARGUMENTS
