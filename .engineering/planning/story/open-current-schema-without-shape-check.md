---
format: aep.planning-md/3
id: story:open-current-schema-without-shape-check
kind: story
status: draft
title: Opening a current PostgreSQL schema costs no DDL
summary: A local open of a current schema skips the temporary-table shape check; hosted validate keeps it
relations:
- serves: vision:O2
- informed_by: story:reject-postgres-rewrite-rules
revision: 1
---
## Outcome

Opening a local PostgreSQL event store whose schema is already current does not build the
`eventlog_expected_*` temporary tables and does not compare the catalog. The open takes the
migration lock, finds the ledger checksum current, every durable table present and every requested
projection registered with the same indexed fields and its table present, and returns. An open in
the transaction that has just created the tables skips the temporary-table comparison too.

## Why

A consumer's PostgreSQL test lane (206 tests on 4 CPUs) runs about 90-98 s on CI against its 100 s
bound. A diagnosis on 2026-11-28 against eventlog 0.10.0 measured where the time goes:

- 1,459 opens per lane run, at 119 ms per reopen and 145 ms per first open.
- `schema::migrate_with_blob_migration` takes 185 s of the 294 s of summed statement time.
- Creating the temporary tables takes 75.4 s and dropping them 11.6 s.
- The catalog comparison takes 56.6 s.
- `CREATE TABLE IF NOT EXISTS` takes 20.5 s.
- About 1.3 M of the 1.975 M inserted rows are catalog rows from that DDL.

A probe patch that skipped the check as described above took the lane's server CPU from 151-171
CPU-s to about 60 CPU-s and its wall time from 63-74 s to about 45 s; all 206 tests passed.
Turning off `fsync`, `synchronous_commit` and `full_page_writes` saved 5 CPU-s and no wall time; a
template database per run saves at most 27 CPU-s. Neither reaches the target.

## Decision

With this change a local open no longer catches a table whose shape changed while the ledger
checksum stayed current. The options were:

- A: accept this for local opens; the hosted `validate()` keeps the full shape check.
- B: keep a cheaper catalog-only check, with no temporary tables, on every open.

The eventlog owner chose A (2026-11-28). The explicit `PostgresEventStore::migrate` and the hosted
`open` keep the full check; `create_projections` still compares each projection table's shape.

## Acceptance

- A test opens a current schema twice. The second open issues no `CREATE`, `DROP` or
  temporary-table statement, judged by the statements a counting proxy saw, not by time.
- A ledger behind the code, a missing durable table, and a projection whose indexed fields changed
  each still run the full migration and shape check, each in its own case.
- The hosted `validate()` path keeps its full shape check: it refuses a table whose shape changed
  while the ledger stayed current.
- An open in the transaction that has just created the tables does not build the temporary tables.
- A 0.10.1 patch release from a maintenance branch, which the consumer can pin.

## Evidence

- The probe patch against eventlog 0.10.0 and the lane logs and scripts that produced the numbers
  above, kept outside this repository by the consumer's diagnosis.
