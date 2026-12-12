# Cloud costs (Phase 6)

Budget: **$20 in total**, GCP and AWS together. Budget alerts at $10 and
$20 on both clouds are a backstop, not a cap: billing data arrives hours
late and an alert stops nothing. The real protection is the routine below.

## Every session

1. `scripts/cloud/leftovers.sh` finds nothing (exit 0) before starting.
2. Run the step (its estimate is in its issue).
3. Run its teardown script, then `scripts/cloud/leftovers.sh` again.
   If anything is left, stop and deal with it before anything else.
4. Add a row below: estimate now, the real cost once the bill shows it
   (usually a day later).

Everything is named `quorum-p6-*` and labelled/tagged `project=quorum-p6`,
so the leftover check and the bills can find it.

## Sessions

| Date | Cloud | What ran | Up for | Estimated | Billed | Leftovers after |
|------|-------|----------|--------|-----------|--------|-----------------|
| (none yet) | | | | | | |

## Running total

| | Estimated | Billed |
|---|---|---|
| GCP | $0.00 | $0.00 |
| AWS | $0.00 | $0.00 |
| **Total (of $20)** | **$0.00** | **$0.00** |
