# Silver 06: reviewed service-date quarantine recovery

## Addendum 23 December 2026: snapshot 1797472176

Status: **deployed on 23 December 2026** and recovered. The registry change was merged
as PR #52 (`82bf259`), imported into the live notebook 06 and re-exported
byte-identical (SHA-256
`45c0606131038e4753a80c97e8092d6f98e8f8c31345a6d1cccdfa5208731480`). This section does
not authorize further imports, job changes or runs. The status and hashes further
below describe the source that was in production before this addendum.

### Recovery outcome (23-26 December 2026)

- One authorized manual run, `643119590391685` (23 December 11:17-11:43 UTC),
  succeeded in incremental mode: 4,202,078 Silver rows, quality `PASSED`, 25
  quarantined rows (the 24 below plus one previously reviewed), Gold `PASS`, Persist
  100 rows inserted.
- The downstream trigger, paused during the diagnosis, was re-enabled at 11:46:22 UTC
  with an unchanged configuration.
- Every scheduled downstream run from 23 December 13:55 UTC to 26 December 07:55 UTC
  succeeded without retries, in incremental mode, with its Persist workflow successful.

### Closure (26 December 2026)

The incident is **closed**.

- Last reviewed sequence: 16 of 16 scheduled runs, 24 December 10:55 UTC to 26 December
  07:55 UTC, all `SUCCESS` and incremental, quality `PASSED`, Gold `PASS`, Persist
  successful, no missed 3-hour cycle.
- The downstream job then had `max_window_seconds` raised from 21600 to 1209600 and an
  e-mail notification on failure added. The previous threshold could not absorb a single
  missed cycle. The first run after the change, `951288052467954` (07:55-08:17 UTC),
  succeeded, including Persist (100 rows inserted).
- Residual risks: an incremental catch-up over several days has never run; the e-mail
  notification has never fired; runs that are never created and Persist failures on
  GitHub are not covered by it.

Effective configuration, the 1800 s preflight margin, rollback and limits are in
[DOWNSTREAM_RUNTIME_ROLLOUT.md](DOWNSTREAM_RUNTIME_ROLLOUT.md#configurazione-effettiva-del-job-downstream-26-dicembre-2026).

### Cause

Notebook 06 failed 29 consecutive downstream runs (17 December 03:31 - 20 December
15:31 UTC) with `service-date exclusion budget exceeded`. A read-only diagnostic of
Bronze trip updates v7627, limited to feeds from 17 December 00:29 UTC, found one
snapshot above the unchanged 0.1% budget:

| Feed timestamp | Entity | Trip | Route | Vehicle | Rows |
| --- | --- | --- | --- | --- | --- |
| 1797472176 (17 December 01:49:36 UTC) | 82 | 10314126 | 314 | A518 | 24 of 2,437 (0.985%) |

The entry requires direction `1`, empty start_time and raw start_date, NULL
service_date and the exact stop keys. Fingerprint:
`62b01f2a1da81da978cdea49730073565de909d0156432443dac16628dba80fc`.
Inventory: `tests/fixtures/silver06_reviewed_24/key_inventory.json`. The registry
grows from 146 to 170 reviewed identities.

The window held one more invalid row (snapshot 1797490164, 1 of 28,881). It is
**not** registered and stays under the ordinary gate. Bronze is unchanged.

Status (4 December 2026): notebook 06 is synchronized with the deployed,
re-exported source below. This PR records an existing production recovery; it
does not deploy a notebook, change a job, or authorize a run.

## Current recovery: two additional reviewed snapshots

The 3 December correction adds exactly 114 identities, in two complete groups:

| Feed timestamp | Entity | Trip | Route | Vehicle | Rows |
| --- | --- | --- | --- | --- | --- |
| 1796089770 | 99 | 10314123 | 314 | A532 | 57 |
| 1796090991 | 1 | 10314123 | 314 | A532 | 57 |

Each entry requires direction `0`, empty start_time and raw start_date, NULL
service_date, and its exact stop keys. NULL is not interchangeable with empty
string. The old 32 identities and their fingerprint are unchanged. The registry
now contains 146 reviewed identities; ordinary invalid rows are separate.

Fingerprint of the combined 114 new keys:
`46c4b152ea33cdafbb2928f8f87c218e6381a19a6cdadadd83cf6532053ef075`.
Per-snapshot fingerprints are
`845d4baeb85a0bf55d9131603bfd41bbc2e345929521d87894c8a13493ea0e59` and
`5b77c66c4c53f8e8460c39b4410fc879ece79a709710f024aac5816b1670f926`.
The bounded test inventory is in `tests/fixtures/silver06_reviewed_114/key_inventory.json`;
no full Bronze observations are included.

Every represented reviewed snapshot must be complete: any subset of whole
groups is allowed (including none), while partial, duplicate or foreign keys
block publication. This replaces the global all-or-none check and works for
full and incremental windows. Validation occurs before any write. The ordinary
0.1% cumulative/per-snapshot gate, conservation, ledger marker lifecycle and
quarantine -> trip_updates -> vehicle_positions -> observations write order
are unchanged. Bronze and the ML contract are unchanged.

Production re-export SHA-256 (exact bytes, LF/CRLF normalization changes this hash):
`bd6039f0e7b1da81eb9cd67f4fffe7bc4623eba47d73b94d68a59187f0ae7205`.
Pre-correction backup SHA-256:
`559b78b5b66a9964e34a71276016b7a87a5f6767c35517379ba01a5f313df99b`.
Compare normalized source as well when Git converts line endings. Restoring
this backup rolls back code only, not Delta writes; the known invalid feed
would block again. Exact data rollback is not assumed.

Existing saved run evidence `1081497523061086` confirms the first automatic
cycle after deployment completed SUCCESS on 3 December, 09:31:21-10:34:08 UTC,
including 06/07/08/13. No new cloud validation is performed by this repository
synchronization. Offline tests exercise real AST-extracted definitions and an
expression double, not Spark/Delta integration.

The hybrid job template remains unchanged: task 14 activation is coordinated
separately in RMI PR #76 (`docs/PERSISTENCE_EVENT_DISPATCH.md` in that repository).
Do not overwrite a live job using the five-task template after task 14 is
activated without reconciling that separately approved addition. E1/O1 deployment
and E2 are outside this synchronization.

## Original November recovery (historical record)

The following sections describe the original 32-row recovery and its original
versions and limits. Current registry counts and source hashes are those above.

## Verified cause and scope

Notebook 06 rebuilds Silver from pinned Bronze versions. Feed `1794498556`
(2026-11-12 15:49:16 UTC) has 33 invalid service dates in 25,366 rows: about
0.1301%, above the unchanged 0.1% per-snapshot gate. Rebuilding the history
repeats this failure even when later ingestion succeeds.

The exception covers exactly the reviewed identities of entity `1255`, trip
`101528146R50972`, vehicle `7740`, stop sequences 2â€“33. The isolated entity
`1308` row is not registered; it retains ordinary exclusion/gate treatment.
No date is invented and no Bronze row is changed.

Canonical identity fields, all represented as strings:
`feed_timestamp, entity_id, trip_id, stop_sequence, stop_id`.
Sort tuples lexicographically, join fields with `|`, join keys with LF without
trailing LF, then SHA-256 over UTF-8. Fingerprint:

`f1e98d9ab7629000f335e0d341c3e4b018bfbe46ba92af06aece03f97ea73867`

The checked content profile also requires empty raw start_date, route_id and
start_time, direction `0`, vehicle `7740`, and NULL service_date. NULL and empty
strings are deliberately distinct. A changed identity/profile is unreviewed,
not automatically quarantined; it must pass the original ordinary gate.
Ingestion timestamps and arrival/departure delays are not profile constraints.

## Implementation and safety

Only notebook 06 changes. Registry and fingerprint are embedded in its source;
there is no runtime dependency on local JSON or an external mutable registry.
The original quality validator and `MAX_INVALID_SERVICE_DATE_RATE=0.001` remain
unchanged. Reviewed rows are excluded from the gate numerator but counted
explicitly in excluded/quarantine diagnostics, never as valid Silver rows.

Conservation requires total = valid-date Silver + reviewed quarantine +
unreviewed invalid rows. Registered quarantine size is at most 32. Registry
corruption, duplicate/foreign quarantine keys, invalid counts, wrong persisted
schema/keys, or ordinary gate violations stop publication.

All existing schema, grain, causal matching (180 seconds), latest-epoch and
output count checks remain in place. Default `allow_silver_overwrite` stays OFF.
With explicit write authorization the order is:

1. Overwrite `rome_transport.silver.trip_updates_quarantine` and verify schema
   and exact key multiset (not merely count).
2. Overwrite/read back `rome_transport.silver.trip_updates`.
3. Overwrite/read back `rome_transport.silver.vehicle_positions`.
4. Overwrite/read back `rome_transport.silver.realtime_trip_stop_observations` LAST.

Separate Delta writes are not atomic across tables. A failure may leave earlier
outputs updated; the observations-last order and existing ALL_SUCCESS chain
protect the dependent job, not independent/manual readers. No new consumer or
concurrent publisher is authorized. Quarantine uses full overwrite, not
append-only audit retention. Bronze remains the unmodified source of truth.

## Local validation and limitations

`python -m unittest discover -s tests -p test_silver06_recovery.py -v` executes
AST-extracted functions and the actual persistence tail from notebook 06 using
small local Spark-expression/transport doubles. It checks real registry keys,
NULL behavior, changed content, original gate, conservation, read-back mismatch,
write failure ordering, write gate OFF and idempotent overwrite.

These are not actual Spark/Delta integration tests. Existing 30 mirror-fixture
test results remain preserved in the external handoff and were not rerun.
No package installation or compute is necessary for local tests.

## Completed Databricks validation

The initial isolated Silver run `1016628906824827` succeeded on 21 November 2026.
The controlled cycle on 22 November also succeeded: Silver
`347496418190254`, enrichment `815655041923187`, scoring input
`1114139366189442`, and operational Gold `46835826666572`.

Silver reported quality PASSED, 32 quarantined rows, two ordinary invalid rows
excluded, zero duplicate observation keys and zero future vehicle positions.
TripUpdates and observations each contained 93,695,962 rows; VehiclePositions
contained 4,864,419 rows. Published Silver versions were 133 / 143 / 194.
Enrichment preserved the observation count. Scoring produced 13,763 rows with
the unchanged 47-feature contract; Gold published manifest version 116 after
its conservation and read-back checks.

These are runtime correctness checks, not evidence of realtime availability:
the source watermark remained 2026-11-22T08:09:39Z and was already stale when
the full cycle completed. They do not validate Neon writes or authorize another
run, deployment or scheduler change.

An independent Silver backup could not be verified within the Free workspace
capacity evidence available. The executed overwrites followed explicit acceptance
that exact rollback to the previous Silver versions was not guaranteed. Do not
assume that time travel or the procedure below guarantees recoverability.

## Deployment and recovery procedure: separate authorization required

The following pre-deployment safeguards remain a procedure for future changes;
their inclusion does not imply that a usable backup or rollback exists today.

1. Review/commit through the canonical Data/ML repository and a reviewed PR;
   no permanent workspace-only change. Preserve source commit and notebook hash.
2. Re-read only relevant job state and active runs immediately before changes.
   Existing downstream job `1084265487272426` was UNPAUSED every 3 hours,
   max_concurrent_runs=1, with ALL_SUCCESS dependencies. The ingestion job
   `195066091322974` was every 20 minutes. These are cached observations, not a
   promise of current state. RMI_ORCHESTRATION_ENABLED=false does not stop them.
3. Obtain explicit authorization for any temporary trigger pause needed to
   prevent automatic execution during workspace update. Do not change it here.
4. Export/preserve the original workspace notebook and record existing Delta
   versions/schemas of all three outputs and quarantine if it already exists.
   Verify retained versions are restorable before allowing overwrites. Capture
   source versions for deterministic replay. Do not VACUUM or change retention.
5. Import only notebook 06, verifying its hash against the reviewed source.
   Changing a workspace notebook used by an active job is an operational change.
6. Obtain explicit authorization for one controlled run, its Free quota use,
   quarantine creation/overwrite and all selected downstream writes. Launching
   the full existing job can execute all four tasks; it is not a 06-only test.

Full rebuild scans historical Bronze and performs matching; 32 quarantined
rows do not imply a cheap 32-row operation. Existing 06 timeout is 2340 seconds;
07/08/13 timeouts were 1680/720/780. This fix adds bounded key collections
(up to 33) and quarantine read-back, but count/validation actions can recompute
large Spark plans. Free usage, execution time and runtime compatibility remain
unmeasured until separately authorized. No paid plan is proposed.

## Controlled sequence: 06 -> 07 -> 08 -> 13

- 06: ordinary gate still passes, expected 32 reviewed rows if the same pinned
  inputs are present; verify conservation, exact quarantine keys, schemas,
  written versions, duplicate count, source max epochs and matching metrics.
- 07: require successful 06; verify it consumes the completed observations,
  enrichment lineage, static coverage and alert/missingness quality.
- 08: require successful 07; verify all 47 unchanged features/contract hash,
  identities, source watermark and preparation timestamp.
- 13: require successful 08; verify Gold lineage and operational denominators.
- Stop on any failed gate/read-back; no manual retry or dependent task bypass.
  Keep GitHub orchestration false. Render validation and persistence require
  later explicit authorization and fresh compatible inputs.

## Rollback: no automatic execution

Before deployment record the original notebook plus exact Delta version for
`trip_updates`, `vehicle_positions`, `realtime_trip_stop_observations` and any
pre-existing quarantine. Do not invent these version numbers from old reports.
If the controlled run fails, stop downstream/concurrent readers under the
approved maintenance procedure and preserve logs/source/written versions.
Restore the original notebook. If partial tables were committed, restore each
affected Delta table to its recorded retained version, observations last,
verify schemas/counts/lineage, then reassess consumers. RESTORE consumes quota
and is itself a write requiring explicit authorization; if versions are not
restorable, stop rather than improvising. A newly created quarantine is retained
for evidence, not automatically dropped. Do not change Bronze, model, threshold,
Neon, Render or GitHub schedules. Reverting code alone does not revert data.

## Cumulative 0.1% gate and quarantine ledger (incremental mode)

The quarantine table keeps its schema but now holds ALL rows with
`service_date IS NULL` (the 32 reviewed rows plus unreviewed invalids). Reviewed
vs unreviewed is derived on read via `reviewed_service_date_exception_expr`; the
32 reviewed keys, hashes and fingerprint are unchanged. The only readers are
notebook 06, `tests/test_silver06_recovery.py` and this document (audited; none
in notebooks 07/08/13, `app/` or SQL).

For an incremental window starting at S (no Bronze scan):
`invalid_hist = ledger(ts<S) - reviewed(ts<S)`, `total_hist = silver(ts<S) + ledger(ts<S)`,
gate = `(invalid_hist + window_invalid) / (total_hist + window_total) <= 0.001`,
identical to full mode. The ledger is rewritten per window with
`replaceWhere feed_timestamp >= S` (no double counting in overlaps); full mode
overwrites it entirely.

Safety (fail closed): the table property `rmi.quarantine_ledger=v1` certifies
that the ledger is coherent with ALL Silver outputs. It is withdrawn before the
first write of ANY run (full or incremental) and set again only after the ledger
and every Silver output (trip_updates, vehicle_positions,
realtime_trip_stop_observations) are written and verified. An absent marker
therefore means "never built" or "interrupted write", and incremental mode
refuses to run (`require_ledger_ready`, reached through
`historical_gate_counts`). Rerunning the same or an earlier window does NOT
reconcile the state and does not unblock it: advancement stays blocked until a
completed full rebuild (default `run_mode=full`) rewrites the ledger and every
Silver table and re-certifies. Cross-table Delta writes are not atomic, so the
marker is the single commit point. Each write carries a unique `userMetadata`
token and the version is found by exactly one match in `DESCRIBE HISTORY` (fail
closed), so a concurrent OPTIMIZE commit cannot be mistaken for the write.

Original checks unchanged: the numerator still excludes the 32 reviewed rows,
`repaired` and the worst-snapshot rate are computed exactly as before (from
`_unreviewed_invalid`), the comparison stays `<= 0.001`, and in full mode the
history terms are 0 so the gate equals the original one. Pinned by
`test_original_gate_semantics_pinned`. The 17 real-Spark tests are skipped
locally (no JVM) and remain UNVERIFIED: no end-to-end equivalence is claimed.

Incremental writes are disabled by default: `run_mode` defaults to `full` and `allow_incremental_write`
to `false`, so without explicit authorization the notebook never writes incrementally. The logical
blockers (`INCREMENTAL_WRITE_BLOCKERS`) are now empty. In the hybrid production Job the preflight task
supplies `run_mode=incremental` (or `full`) and `allow_incremental_write=true`; the fail-closed checks
(overwrite flag, ledger readiness, cumulative gate, consistency assertions that raise before any write)
remain in force. See `DOWNSTREAM_RUNTIME_ROLLOUT.md`.
