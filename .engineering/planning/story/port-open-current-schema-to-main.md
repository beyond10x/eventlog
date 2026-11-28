---
format: aep.planning-md/3
id: story:port-open-current-schema-to-main
kind: story
status: draft
title: Opening a current PostgreSQL schema costs no DDL on main
relations:
- serves: vision:O2
- informed_by: story:reject-postgres-rewrite-rules
revision: 1
---
## Outcome

On `main` (0.11.0 and later), a local open of a current PostgreSQL schema issues no DDL, as 0.10.1
does on `maint/0.10`. The open takes the migration lock, finds the ledger checksum current, every
durable table and named index present and every requested projection registered with the same
indexed fields and its table holding every index of the 0.11.0 projection layout, and returns
without building the `eventlog_expected_*` temporary tables or comparing the catalog.
`PostgresEventStore::migrate` and the hosted `open` keep the full comparison (decision A of
`story:open-current-schema-without-shape-check`).

## Why

`story:open-current-schema-without-shape-check` shipped in 0.10.1 from `maint/0.10`, cut at tag
0.10.0, because `main` carries 0.11.0's breaking schema edition. Its commit (ec15d226, merged as
c3a8db5d) merges onto `main` with a conflict in `CHANGELOG.md` only, but one part does not carry
over:

- The table, named-index and ledger checks of the skip port as written, and so do the three call
  sites.
- The projection-index check matches 0.10.0's projection index definition. `main` builds projection
  tables differently: `projection_indexes(fields)`, a generated digest column per indexed field
  (`idx_N_digest`) and the page index `<table>_key_c`. On `main` that check never matches, so
  `create_projections` would always run the full comparison: safe, with no saving.
- The test `a_missing_index…` expects one projection index; `main` has two.

Without this port, a consumer that moves from 0.10.1 to 0.11.x gets the full comparison on every
open again: 152 round trips per open instead of 14 (`postgres.open.round_trips`), and about 89 ms
instead of 16 ms per open of a current schema.

## Acceptance

- The acceptance cases of `story:open-current-schema-without-shape-check` (`schema::open_current_tests`)
  pass on `main`, with `a_missing_index…` adapted to the 0.11.0 projection layout.
- A projection whose digest column or `<table>_key_c` index is missing runs the full check on a
  local open; one case each.
- `bash scripts/gate.sh` and `bash scripts/gate.sh --kpi` are green; `postgres.open.round_trips`
  falls on `main` as it did on `maint/0.10`.
- The six regressions that 0.10.1 moved to `PostgresEventStore::migrate` are moved the same way on
  `main`.
- `website/docs/releases.md` on `main` gains the 0.10.1 section.
