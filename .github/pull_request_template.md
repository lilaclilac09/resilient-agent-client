<!-- Acceptance standard: ACCEPTANCE.md. CI fails if any field below is empty. -->

## summary

- [ ] UI change: screenshot at 390×844 + interaction proof attached

Do not mark ready based only on code inspection.

## evidence

Use one `txt` fenced block with all eight labels exactly once, in the order shown. `safe to merge:` is one of `yes` / `no` / `yes after manual env/config step`. Keep this block at the end of the PR body: the shared acceptance check reads any text after it as part of `safe to merge`.

```txt
root cause:
files changed:
checks run:
manual QA:
verification:
remaining risks:
manual steps:
safe to merge:
```
