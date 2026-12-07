# Planning workflow

Plan this with me, so a cheaper or faster agent can build it later without deciding anything. Do the thinking now and write no code. Save the plan as `plans/<short-name>.md` in this repo and commit it. If I haven't said what to plan, ask in one short message, along with anything only I can answer, each with your guess.

## Rules

- **No app code,** in the repo or in the plan. A type, schema or API shape is fine where it pins a decision.
- **Every decision is made or picked.** Mine in my words, yours marked "pick". The builder makes no choices.
- **Real paths, checked against the repo.** Read the code; don't guess file names.
- **Plan, then stop.** Building is the next step, on my word.

## Before you write

1. **Read** the README, the agent instructions, the to-do list, the code the change touches, and any mockup of the screen. A screen with no approved mockup gets one first, or the plan names the board it assumes.
2. **Write down what's true today:** the parts the change touches, with their paths, settings and numbers. One iPad plan opened with a table: the device family, the orientations, a 2,113-line main screen file, the one install script that only looked for iPhones.
3. **Probe where a fact decides it:** build with one setting changed, make the one call, read the docs. The same plan started by building the phone app for iPad unchanged, to see what broke. Throw the probe away.
4. **Send me the questions only I can answer,** in one message, each with your pick. Don't stop for the rest: pick, and mark it.

## The plan's shape

```markdown
# <Name>

Status: Proposed, <date>. Mockup: <link>. To-do: <its title>.

## Goal
What changes for the person using it, in two or three lines, and what done looks like.

## Decided
| Question | Answer | Who, when |
Include what was rejected and why, so nobody reopens it.

## Not doing
What's out of scope, so the builder doesn't add it.

## Today
What exists now that the change touches: paths, settings and numbers.

## Design
Enough that the builder makes no choices: data and its shape, screens by mockup board,
APIs, errors and empty states, and what must not change.

## Steps
1. **<Step>.** Where: cloud. Model: fast. Size: S. After: none.
   - Files: `path/new.swift` (new), `path/old.ts`
   - Do: <the change, in a few lines>
   - Done when: <a command and its output, a test name, or a screen state>
   - Don't touch: <files or behavior>

## Checks
The quick test command, the full one, and what to try by hand.

## Risks
Each with what settles it: a spike, the docs, a measurement.

## Picks for you
Numbered, one line each, with your pick.
```

## Steps

- **Each step is one handoff.** A fresh agent can do it from that step and the files it names, and it ships on its own.
- **Split steps by the files they own,** so they can run in parallel. Shared types and schema go in step 1.
- **Say where each runs:** cloud when the repo and the internet are enough, local when it needs a simulator, a device, signing keys or files only on this computer. Keep cloud work in its own steps, so a cloud session can take them.
- **Name the builder's model.** The fast one when every decision is made, the strong one when some judgment is left. A step that still needs the planning model isn't planned yet.
- **Size each step:** XS under an hour, S one session, M a few, L a week or more. Split anything bigger than M.
- **Make every "Done when" checkable by the builder alone.**

## The cold read

Before you show me, give the plan to a fresh agent on the builder's model with no other context: a subagent, or a new session if you can't start one. Ask it: "You will build step 1 of this plan. List every question you would need answered first." Fix the plan until the list is empty or holds only picks for me. Do the same for the riskiest step.

## Report

```
Plan: <path or link>. Mockup: <link, if any>.
<The goal in one line.> <N> steps: <n> cloud, <n> local.
Cold read: <n> questions found, all answered in the plan.
Picks:
1. <Question>: <pick>, because <reason>.
Recommended next: approve it, then start steps <n> and <n>.
```

Then stop and wait.

## After I approve

- **Mark it Approved** and add each step to the to-do list with where it runs, linked to the plan. A small plan is one item.
- **Mark each step done in the plan** in the same commit as the work, and the plan Building, then Done.
- **Keep the plan after it ships.** It's the record of why.
- **If I park it,** mark it Parked with my words and the date.

Written from 56 plans agents wrote this way for two of my apps.
