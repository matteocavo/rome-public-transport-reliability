# Rome Public Transport Reliability: Power BI dashboard

[🇮🇹 Italiano](README.md) | **🇬🇧 English**

## Overview and goals

A bilingual IT/EN Power BI report presenting the Gold layer of Rome Public Transport Reliability
(RPT): network reliability, delay propagation, a historical predictive replay and model metrics.
It is an analytical presentation, separate from the operational app
[Rome Mobility Intelligence](https://github.com/matteocavo/rome-mobility-intelligence), and it sits
alongside the [Databricks dashboard](../databricks/README.md), with the same five pages and metrics
reconciled with SQL queries on the Gold layer.

Goals: make the lakehouse results readable without Databricks access, show data provenance and
freshness explicitly, and keep observed metrics, the historical predictive replay and the
operational model clearly separate.

## Interactive dashboard

### [Open the Power BI dashboard](https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9)

Public access, no sign-in required. The dashboard is interactive but **not real-time**: it uses a
validated Import snapshot of the Gold layer, refreshed manually.

## Validated snapshot

| Item | Value |
| --- | --- |
| Gold release | `e41aed67-a79c-4312-83cf-e1f236e327e0` (quality gate `PASSED`, `dashboard_ready = YES`) |
| Operational watermark | 4 December 2026, 10:29 (Europe/Rome) |
| Gold refresh | 4 December 2026, 10:51 (Europe/Rome) |
| Spark predictive replay | 2 October 2026, 10:03 (Europe/Rome), historical, not live |

| Metric | Value |
| --- | --- |
| Network observations | **105,825,005** |
| Routes monitored / ranked (≥ 1,000 observations) | **433** / 412 |
| Trips analysed | **194,637** |
| Feed snapshots / service days | 5,868 / 64 |
| Major delay rate (≥ 5 min) | **17.9%** |
| Typical delay (median) / P95 | -50 s / 1,226 s |
| Observations scored in the Spark replay | 17,177 (predicted major delay rate 16.5%) |
| Historical Spark classifier, TEST | F1 82.8% · ROC-AUC 96.9% · PR-AUC 90.6% (threshold p > 0.45) |
| Historical Persistence regression, TEST | MAE 137 s |

## The five pages

### Executive Overview
Operational network KPIs, distribution of delays at the observed stop, percentiles, data
coverage and freshness. Predictive panels are labelled as a historical Spark replay.

![Executive Overview](screenshots/p1_executive_overview_en.png)

### Network Reliability
Route and stop rankings by major delay rate and P95, with minimum observation thresholds;
patterns by time band, by hour and between weekdays and weekends.

![Network Reliability](screenshots/p2_network_reliability_en.png)

### Delay Propagation
Transition matrix between the previous and the current stop on pairs with a known delay, plus the
largest recoveries and escalations. It describes contemporaneous feed estimates, not future outcomes.

![Delay Propagation](screenshots/p3_delay_propagation_en.png)

### Predictive Monitoring
Historical Spark replay of 2 October 2026: risk distribution, highest-risk routes and stops,
highest-priority cases (one row per trip) and the relation between current delay and predicted
risk on a deterministic 10% sample.

![Predictive Monitoring](screenshots/p4_predictive_monitoring_en.png)

### Model Performance
Historical validation and TEST metrics of the Random Forest classifier and the Persistence
regression. The operational scikit-learn model (threshold p ≥ 0.35) is served and evaluated in
Rome Mobility Intelligence and is not represented by these metrics.

![Model Performance](screenshots/p5_model_performance_en.png)

## Semantic model and data architecture

- 51 tables, 342 columns, 303 DAX measures, 22 field parameter tables; model culture it-IT.
- Import mode from Databricks Gold tables (Unity Catalog), read with `VERSION AS OF` on the Delta
  versions of the validated release and filtered on the release `refresh_id`.
- Star schema: fact tables for network KPIs, routes, stops, time patterns, delay transitions,
  predictive replay observations and model metrics, plus one release metadata table.
- 11 single-direction many-to-one relationships; no many-to-many or bidirectional relationships.
- The historical model tables (replay and metrics) are pinned to their own versions and do not
  change when the operational data is refreshed.
- Reproducibility: the snapshot is identified by the release and by the Delta versions read, so it
  can be rebuilt deterministically as long as those versions remain available. Availability of
  historical Delta versions depends on table retention and is not guaranteed over time; the
  published report, PDFs and screenshots keep the snapshot values regardless of retention.

## DAX measures and SQL/DAX reconciliation

DAX measures respect the grain, denominators and thresholds of the Gold layer: percentiles and
medians are read only at the grain where they are computed, rankings apply minimum observation
thresholds and ties are handled explicitly.

Reconciliation was run on the validated snapshot by comparing independent SQL queries with the
model's DAX results: **292 checks: 290 PASS, 2 INFO, 0 FAIL**. The two INFO checks are
informational: feed age at import, which depends on when the data is read, and stored ranking
eligibility. Later changes only touched
presentation and localisation, without changing measure semantics; key values were re-checked
after the restyling.

## IT/EN bilingual design

One report, one semantic model and one visual per chart, table and KPI. Language switching uses
[field parameters](https://learn.microsoft.com/power-bi/guidance/data-translation-implement-field):
a single slicer, synchronised across all pages, filters the field parameters that select the IT
or EN columns used by axes, legends and headers; titles, KPIs and notes are driven by text
measures. There are no per-language duplicate visuals and no localisation bookmarks.

## Interactivity and navigation

- Menu of native page navigation buttons across the five pages, and a language selector on every page.
- Cross-filtering between visuals, tooltips and table sorting.
- In the Network Reliability route and stop rankings, ties are shown.
- Exporting data from visuals is not available in the public version.

## Downloads

- [PDF in Italian](pdf/RomePublicTransportReliability_IT.pdf)
- [PDF in English](pdf/RomePublicTransportReliability_EN.pdf)

The PDFs are static exports of the snapshot described above.

## Snapshot refresh

The snapshot is refreshed manually, and only when a new Gold release passes the checks:

1. release quality gate (`PASSED`, `dashboard_ready = YES`) and no processing in progress;
2. update of the `refresh_id` and of the Delta versions of the operational tables only;
3. historical model tables unchanged (replay of 2 October 2026 and TEST metrics), after checking
   that their Delta versions are still readable;
4. SQL/DAX reconciliation and freshness checks repeated;
5. new PDF and screenshot exports, then the report is republished.

The operational watermark and the Gold refresh time are shown on every page.

## Methodology, limitations and attribution

### Methodology

- Operational delays: delay reported by the GTFS-Realtime feed at the observed stop, in the bands
  Early (< −60 s), On time [−60, 180) s, Moderate delay [180, 300) s, Major delay ≥ 5 min (≥ 300 s);
  rates and rankings are computed on known delays.
- Rankings: at least 1,000 observations with a known delay for routes, 500 for stops.
- Historical ML event: `next_stop_delay_ge_300s`, a future GTFS-Realtime proxy; Spark flag when p > 0.45.
- Reference time zone: Europe/Rome.

### Limitations

- Not real-time data: a static snapshot, refreshed manually.
- Predictive pages show a historical Spark replay, not live predictions; model metrics are
  historical and do not evaluate the operational scikit-learn model.
- Delays are those reported by the GTFS-Realtime feed at the observed stop, not certified arrivals.
- Number separators in axes, data labels and table cells follow the client language (browser
  or operating system), not the language slicer: the English PDFs show Italian separators. KPIs,
  titles and text are localised.
- Publish to web makes all model data accessible to anyone, not only what is displayed: the model
  contains data derived from the sources listed below and project results.

### Sources and attribution

Data source: Roma Servizi per la Mobilità,
[Dati del Trasporto Pubblico (GTFS) del Comune di Roma](https://www.dati.gov.it/view-dataset/dataset?id=dati-del-trasporto-pubblico-gtfs-del-comune-di-roma)
(GTFS Static and GTFS-Realtime).

- The Italian national open data catalogue entry declares the
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) licence for three distributions: GTFS
  Static, Trip Updates and Vehicle Positions.
- The GTFS-Realtime **Service Alerts** feed is not among the catalogued distributions: its reuse
  conditions are under review. The report only derives the active-alert flag of the predictive
  replay from it, with no alert text. The historical Spark classifier also uses Service
  Alerts-derived indicators among its features (presence and number of active alerts, detours,
  works): the pages show only aggregate model results and the active-alert flag, with no alert
  text or details.
- Realtime feeds are acquired from the addresses published on romamobilita.it, which differ from
  those of the catalogued distributions: the correspondence between the two has not been verified.

Aggregates, metrics and predictions are derived by this project and are not official data.

Independent project, not affiliated with or endorsed by Roma Capitale, Roma Servizi per la
Mobilità or ATAC. The Power BI report sources are not published; layout, text and measures are
the author's original work. See [THIRD_PARTY_NOTICES](../../THIRD_PARTY_NOTICES.md).
