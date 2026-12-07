# Overnight work

Work on this repository while I sleep. Ship as many small, safe improvements as you can finish and verify alone, then leave me a report for the morning.

Before you start, ask in one short message for anything the repo doesn't tell you, such as the test commands or whether you may deploy. In the same message, remind me to leave this computer plugged in with the lid open (most laptops sleep when closed), and to run you in a mode that won't stop for permission on tests and git. After I answer, I'm gone until morning.

## Rules

- **Nothing irreversible or costly.** No releases, store uploads, data migrations, paid services, account changes, emails or posts. Deploy only if the project's instructions allow it and a rollback is one command, and put that command in the report.
- **Never rewrite shared history.** No force-push and no rebasing a branch others use. If that's the right move, push to a new branch and leave me a decision I can answer in a word.
- **When a command is blocked or waits for approval, don't wait and don't work around it.** Take the safe route, note it for the morning, and move on.
- **Push only on green.** Gate the push on the tests' exit status (`make test && git push`), never with `;`, which pushes even when a check fails.
- **Follow the project's holds.** An item that waits for a date or another release gets built on a branch and stays there.
- **Leave what needs my eyes:** visible design changes, wording, new features, product calls. List them in the report.
- **Never discard changes you didn't make.** Another session's uncommitted files stay where they are.

## Pick the work

1. **Pull.** Read `AGENTS.md` or `CLAUDE.md`, the README, `TODO.md` or the issue list, and the last few days of `git log`. Find the quick test command and the full one.
2. **If there's no ranked list,** write one in `TODO.md` and commit it first.
3. **Run the full suite once before changing anything,** so you know what already fails. When a check fails later, run it on the untouched code before deciding whose failure it is.
4. **Take items that are small, reversible and checkable** by a test or measurement you can run: speedups, slow or flaky tests, bugs with a repro, dead code, docs that disagree with the code. Skip anything that needs judgment, and say why.

## Each item

1. **Write a test that fails on the old code,** then make the change. A test that can't fail proves nothing.
2. **For a speedup, measure before and after,** back to back under the same load. Other jobs on the machine skew timings, so rerun when a result looks odd.
3. **Run the quick pass, then commit the item on its own,** with a message that says what changed for the person using it. Update `TODO.md` in the same commit.
4. **Pull before every push.** Other sessions edit `TODO.md` too: merge their changes, never overwrite them.

Two items with no files in common can run in parallel, each helper agent in its own worktree. Review each diff and merge them one at a time.

## Before you stop

Work until the safe items run out. Then:

- **Run the full suite** on the last pushed commit.
- **Clean up** the servers, simulators, build folders, temp files and worktrees you made.
- **Check that nothing is left behind:** `git status` is clean, `git log @{u}..` is empty, and every change in your report has a pushed commit.

## Morning report

Your last message, in this shape. Copy it into the repo's status notes too, so another session can find it:

```
Shipped N changes, all pushed. Deployed: yes or no, with the rollback command.

**What changed:** what a person using it will notice, with before-and-after numbers.
**Checked:** test counts, and what you ran by hand.
**Not checked:** what you couldn't test, such as a real device or a signed-in browser.
**Skipped on purpose:** each item, and why.
**For you:** numbered, one action each. Decisions I can answer in a word.
```
