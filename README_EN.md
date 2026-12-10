# Rome Public Transport Reliability & Delay Prediction

[🇮🇹 Italiano](README.md) | **🇬🇧 English**

A Databricks lakehouse that measures the reliability of Rome's public transport from the official
GTFS and GTFS-Realtime feeds: verifiable ingestion, explicit Data Quality, temporal feature
engineering with leakage controls, historical delay modelling and BI dashboards on Gold.

**Stack:** Databricks · Apache Spark / PySpark · Delta Lake · Unity Catalog · MLflow · Databricks SQL · Databricks AI/BI Dashboards · Power BI · DAX · Python · SQL

> **Published on dati.gov.it**, in the national open data reuse showcase managed by AgID, the
> Agency for Digital Italy: Visualisation · Transport · source Roma Servizi per la Mobilità.
> [View the entry](https://www.dati.gov.it/node/542). Independent, open source project:
> inclusion in the showcase does not imply any institutional affiliation.

## Explore the project

- **[Open the interactive Power BI dashboard](https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9)**: bilingual IT/EN report on a validated Gold
  snapshot, no sign-in required · [Power BI documentation](dashboard/powerbi/README_EN.md)
- **Databricks AI/BI dashboard**: [full PDF](dashboard/databricks/pdf/Affidabilita_Trasporto_Pubblico_Roma.pdf) · [Databricks documentation](dashboard/databricks/README.md);
  the interactive version requires Databricks authentication
- **Rome Mobility Intelligence**: [public application](https://matteocavo.github.io/rome-mobility-intelligence/)
  · [repository](https://github.com/matteocavo/rome-mobility-intelligence)

<table>
  <tr>
    <td width="50%" align="center" valign="top">
      <img src="dashboard/powerbi/screenshots/p1_executive_overview_en.png"
           alt="Executive Overview - Power BI dashboard" width="100%">
      <br>
      <em>Power BI · Executive Overview, Gold snapshot of 4 December 2026.</em>
      <br>
      <a href="https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9">Interactive dashboard</a> ·
      <a href="dashboard/powerbi/README_EN.md">documentation</a>
    </td>
    <td width="50%" align="center" valign="top">
      <img src="dashboard/databricks/screenshots/overview.png"
           alt="Executive Overview - Databricks AI/BI dashboard" width="100%">
      <br>
      <em>Databricks AI/BI · Executive Overview, static export of 26 October 2026.</em>
      <br>
      <a href="dashboard/databricks/pdf/Affidabilita_Trasporto_Pubblico_Roma.pdf">Full PDF</a> ·
      <a href="dashboard/databricks/README.md">documentation</a> ·
      interactive version requires Databricks authentication
    </td>
  </tr>
</table>

## Key results

| Area | Result |
| --- | --- |
| Labelled dataset | **9,975,703** observations after the quality filter, 412 routes, 82,936 trips, 8 service dates |
| Data Quality | **31,317** labels (0.31%) excluded by a documented ±12-hour rule; 99.8% fell between 21:00 and 03:59 |
| Delay ≥ 5 min classification | RandomForest, TEST: **F1 0.8283**, **PR-AUC 0.9063**, ROC-AUC 0.9690 |
| Regression | Persistence, TEST: **MAE 136.98 s**, R² 0.6940; more complex models did not beat it in validation |
| Propagation | When the current stop is already delayed ≥ 5 min, the next one is in **88.7%** of cases |
| Time bands | Share of delays ≥ 5 min from **6.6%** at night to **25.2%** in the evening, peaking at **30.3%** at 20:00 |
| Runtime | Ingestion scheduled every 20 minutes and a hybrid downstream refresh scheduled every 3 hours, into an operational Gold layer with quality checks |

The ML metrics are **historical Spark results** on a frozen TEST set, not the performance of the
operational model. The analytical results are descriptive associations, not causal effects.

## RPT and Rome Mobility Intelligence

| Project | Role | Responsibilities |
| --- | --- | --- |
| **Rome Public Transport Reliability (RPT)**, this repository | Data Engineering, Lakehouse, ML research and Business Intelligence | GTFS/GTFS-RT ingestion, Bronze/Silver/Gold, Data Quality, feature engineering, data contracts, historical Spark training and evaluation, historical analytics, Databricks dashboard and Power BI layer |
| **[Rome Mobility Intelligence (RMI)](https://github.com/matteocavo/rome-mobility-intelligence)** | Linked public application | FastAPI/scikit-learn runtime, operational serving, prediction history and frontend ([public application](https://matteocavo.github.io/rome-mobility-intelligence/)) |

RPT provides the downstream data and contracts; RMI owns the operational scikit-learn model, its
artifacts, its evaluation and its versioning. The two repositories have independent development
and versioning cycles. The Spark ML in this repository remains **historical / experimental** and
is not the operational runtime.

## Goal

How much delay at the next stop is predictable? What is the probability of a delay ≥ 5 min?
Which routes, stops and time bands show the greatest reliability problems?

The project answers by combining Data Engineering, temporal feature engineering, baseline
comparison, ML evaluation, SQL analysis and BI. It is a portfolio project oriented towards the needs
of local mobility operators; it does not imply operational adoption by Roma Capitale. The
[PACE methodology](docs/PACE.md) documents rationale, decisions, results and deviations from the
initial plan.

## Architecture

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/architecture/rpt-architecture-en-dark.svg">
  <img src="docs/images/architecture/rpt-architecture-en-light.svg" width="640" alt="RPT architecture: GTFS, Bronze/Silver/Gold lakehouse, historical ML, BI and RMI integration">
</picture>
</p>

Detailed notebook, Job and flow diagram: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

GTFS Static follows a separate path (notebooks 01–03) and enriches realtime data in notebook 07;
notebook 05 ingests only the GTFS-Realtime feeds. Notebooks 06a–14 make up the downstream Job,
with one run at a time and ALL_SUCCESS dependencies
([template](jobs/downstream_hybrid_refresh.json)). There are two distinct flows towards RMI: the
RMI backend reads the scoring input with read-only SQL queries, while task 14 only starts the
Persist workflow through `workflow_dispatch`, without transferring data. The dashed line marks the
historical Spark ML reference. Delta tables are governed by Unity Catalog and the dashboard queries
Gold only. The operational runtime is scikit-learn in RMI, not Spark PipelineModel
([ADR-001](docs/ARCHITECTURE_DECISIONS.md)).

## Project status

Summary as of **10 December 2026**, based on the versioned evidence linked. It is not an SLA and
makes no claim about data freshness at any later point in time. The frequencies shown describe
the planned Job configuration and do not guarantee continuous execution.

| Component | Status | Evidence |
| --- | --- | --- |
| Lakehouse, features, labels, training, TEST, replay, Gold, dashboard | Implemented and historically validated | [PACE](docs/PACE.md) |
| GTFS-Realtime ingestion | Operational, scheduled every **20 minutes** (10 minutes until November 2026) | [Ingestion audit](docs/INGESTION_AUDIT.md#frequenza-di-ingestion) |
| Downstream Job `06a → 06 → 07 → 08 → 13 → 14` | Operational, scheduled every 3 hours in hybrid incremental/full mode; initial validation on 28 November, routine monitoring | [Downstream rollout](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#modalità-ibrida-incrementalfull-2728-novembre-2026) |
| Persist dispatch to RMI (task 14) | Active since 4 December; first cycle verified, long-term reliability not demonstrated | [Configuration and limitations](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#dispatch-persist-dopo-gold-4-dicembre-2026) |
| Silver and Data Quality hardening | Completed: service-date gate, quarantine with ledger (gate ≤ 0.001), recovery | [Service dates](docs/SERVICE_DATE_QUALITY.md) · [Silver 06](docs/SILVER_06_RECOVERY.md) |
| Stale scoring source protection (tasks 08/14) | Deployed on 9 December: corrected notebooks 08 and 14, including automatic `OPTIMIZE` handling; seven-night operational validation **in progress** | [RMI #93](https://github.com/matteocavo/rome-mobility-intelligence/issues/93) |
| E1/O1 key pruning (notebook 08) | Merged, real-data benchmark −28.6%, **not deployed** | [RPT #38](https://github.com/matteocavo/rome-public-transport-reliability/issues/38) · [details](docs/CURRENT_SCORING.md#pruning-per-chiave-e1o1-rpt-38) |
| Gold Snapshot (handled in RMI) | Prepared, **not active** | [RMI](https://github.com/matteocavo/rome-mobility-intelligence) |
| Power BI | Bilingual report published online on a validated Gold snapshot of 4 December 2026, refreshed manually; report sources kept private | [Interactive dashboard](https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9) · [Power BI layer](dashboard/powerbi/README_EN.md) |
| Spark ML deployment | Replaced by RMI's scikit-learn runtime; kept as reference | [Model serving](docs/MODEL_SERVING.md) |

Next steps, with no guaranteed dates: sustainability on the Free plan, validation of RMI #93,
E1/O1 deployment, Gold Snapshot and rotation of the dispatch PAT. The
[roadmap](docs/ROADMAP.md) keeps the original A–K plan.

## Data sources

Roma Servizi per la Mobilità publishes GTFS Static (routes, trips, stops, timetables, calendars,
shapes) and GTFS-Realtime (Trip Updates, Vehicle Positions, Service Alerts). Snapshots are archived
in Delta and `rome_transport.bronze.ingestion_runs` records their status and errors. GTFS Static
files are not versioned because of their size: in Databricks they are read from Unity Catalog volumes.

## Pipeline

| Notebook | Responsibility |
| --- | --- |
| 01–03 | Environment setup and GTFS Static into Bronze/Silver |
| 04–05 | Realtime acquisition, scheduled collection and ingestion audit |
| 06a | Downstream preflight: fail-closed incremental/full selection |
| 06–07 | Realtime Silver, causal position matching, enrichment with timetables and alerts |
| 08 | Temporal, stop, vehicle, spatial, alert and history features; current scoring input |
| 09 | Next-stop labelling, provenance and quality filter |
| 10–11 | Baselines, experiments, validation tuning and TEST evaluation with frozen decisions |
| 12, 12a, 12b | Reference Spark replay and persistence/inference; gates OFF, path replaced |
| 13 | Analytical and operational Gold, quality checks and refresh metadata |
| 14 | Dispatch of RMI's Persist workflow ([canonical source](https://github.com/matteocavo/rome-mobility-intelligence/blob/1e0f116/databricks/14_trigger_persist_workflow.py)) |
| 99 | Realtime pipeline health check |

Main tables: `rome_transport.silver.realtime_enriched_observations`,
`rome_transport.features.next_stop_delay_features`, `rome_transport.features.next_stop_delay_labeled`.

## Data quality and leakage controls

Controls implemented to limit the risk of temporal leakage:

- Vehicle positions are matched with a **causal backward as-of** join on vehicle and trip: only
  positions not later than the Trip Update, at most **180 seconds** old.
- Lags and windows use previous stops in the same snapshot; historical aggregates use strictly
  earlier feed timestamps.
- The target uses the first later valid snapshot of the same trip, service date and stop, within
  **30 minutes**. Future outcomes are labels only, excluded from inputs and operational outputs.
- Chronological split of about **70/15/15**, preprocessing fitted on train, labels crossing
  partition boundaries excluded. Models and thresholds chosen on validation and frozen before TEST.

### Label quality filter

Before the final filter, the 2 October dataset contained **10,007,020** labels. Cumulative counts:

| Absolute realised delay | Rows |
| --- | ---: |
| > 1 hour | 104,719 |
| > 2 hours | 39,008 |
| > 4 hours | 33,850 |
| > 12 hours | 31,317 |

The 31,317 labels beyond ±12 hours (0.31%) fell **99.8%** between 21:00 and 03:59, and only 36.3%
already exceeded ±12 hours in the provisional target. This concentration supports interpreting
them as artefacts of the midnight rollover, the GTFS service day and feed timing rather than
plausible operational delays; it does not imply that all night-time data is invalid. Inclusion rule:

```sql
ABS(target_realized_next_stop_delay_seconds) <= 43200  -- MAX_PLAUSIBLE_ABS_REALIZED_DELAY_SECONDS
```

It is an **evidence-based quality rule**, not arbitrary outlier removal or clipping: delays above
1, 2 or 4 hours remain admissible, excluded labels are not corrected and ±12 hours is not a
universal GTFS threshold. Result: **9,975,703** observations in
`rome_transport.features.next_stop_delay_labeled`.

| Coverage | Value |
| --- | ---: |
| Realtime snapshots | 964 |
| Service dates | 8 |
| Routes | 412 |
| Trips | 82,936 |
| Vehicles | 2,157 |

Counts are per observation on the labelled feeds, not on the full scheduled service.

## Historical Machine Learning results

**Regression: Persistence**, i.e. `current_arrival_delay_seconds` with a **−71 seconds** fallback
(train median). More complex models did not improve on it enough in validation.

| TEST metric | Value |
| --- | ---: |
| MAE | 136.9818 s |
| RMSE | 401.8525 s |
| R² | 0.6940 |
| WAPE | 0.3293 |

**Classification: RandomForestClassifier** (`numTrees=100`, `maxDepth=10`,
`minInstancesPerNode=5`, `featureSubsetStrategy="sqrt"`, `maxBins=32`, `seed=42`), with
`predicted_major_delay_flag = major_delay_probability > 0.45`. The comparison is strictly greater
than and the threshold was fixed before TEST.

| TEST metric | Value |
| --- | ---: |
| Accuracy | 0.9401 |
| Precision | 0.8450 |
| Recall | 0.8123 |
| F1 | 0.8283 |
| ROC-AUC | 0.9690 |
| PR-AUC | 0.9063 |

Frozen Spark results, not the performance of RMI's scikit-learn model, which has its own
evaluation and threshold.

### Semantic contract: Delay ≥ 5 min

`next_stop_delay_ge_300s` is the **GTFS-Realtime proxy for a next-stop delay ≥ 300 seconds**,
observed in a later feed rather than as a certified arrival; `major_delay_probability` is its
probability.

| Delay band | Seconds |
| --- | --- |
| Early (`early`) | `< -60` |
| On time (`on_time`) | `[-60, 180)` |
| Moderate (`moderate_delay`) | `[180, 300)` |
| Delay ≥ 5 min (`major_delay`) | `>= 300` |

Probability bands (`risk_band`): Low `p < 0.20`, Medium `0.20 <= p <= 0.45`, High
`0.45 < p < 0.80`, Critical `p >= 0.80`. `is_currently_delayed_flag` (`> 60` s) is a feature,
distinct from the target.

The `historical_latest_snapshot_replay` (2 October, 17,177 rows, predicted share 0.16481) reuses
the labelled population: it is neither current scoring nor a live API, and no Spark registration
succeeded in production ([model serving](docs/MODEL_SERVING.md)).

## Gold analytics layer

| Table in `rome_transport.gold` | Purpose and grain |
| --- | --- |
| `executive_overview` | Network KPIs and latest prediction summary; one row |
| `route_reliability` | Reliability by route |
| `stop_reliability` | Reliability in the context of the current stop |
| `temporal_reliability` | Service date, day of week and feed hour |
| `delay_propagation` | Combinations of current and previous delay bands |
| `predictive_operations` | Scoring observations, without future labels |
| `model_performance` | Frozen results by task, dataset and metric |
| `analytics_refresh_metadata` | Source versions and refresh audit |

The `ops_` fields describe reported delays at the observed stop; unprefixed historical columns
keep the future ≥ 300-second proxy, with a different population and denominator. Rankings require
at least 1,000 observations per route and 500 per stop
([definitions](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#gold-operativo-e-riferimenti-storici-separati)).

**Future proxy, 9,975,703 observations:** mean 24.7 s, median −71 s, P95 1,198 s, P99 3,102 s,
share ≥ 5 min **0.18831** (weekdays 0.18574, weekend 0.19748; from Night 0.06551 to Evening
0.25224, peak 0.30286 at 20:00). When the current stop is already ≥ 5 min, the next one is in
**0.88714** of cases (about 1.64 million observations); from On time to ≥ 5 min in 0.51389.
Full results in [PACE](docs/PACE.md).

## Dashboard

**Affidabilità del Trasporto Pubblico di Roma** (Rome Public Transport Reliability) is a
Databricks AI/BI dashboard on Gold-only datasets, with five pages: Executive Overview, Network
Reliability, Delay Propagation, Predictive Monitoring, Model Performance. The Italian interface
is intentional.

<p align="center">
  <img src="dashboard/databricks/screenshots/propagation.png"
       alt="Delay Propagation"
       width="100%">
  <br>
  <em>Shares of transitions between delay estimates within the same snapshot</em>
</p>

<p align="center">
  <img src="dashboard/databricks/screenshots/predictive.png"
       alt="Predictive Monitoring"
       width="100%">
  <br>
  <em>Historical Spark predictive replay of 2 October 2026; not live inference</em>
</p>

<p align="center">
  <img src="dashboard/databricks/screenshots/model-performance.png"
       alt="Model Performance"
       width="100%">
  <br>
  <em>Historical Spark/Persistence TEST metrics; the operational scikit-learn model is evaluated in RMI</em>
</p>

The interactive version requires Databricks authentication; the repository contains the
[full PDF](dashboard/databricks/pdf/Affidabilita_Trasporto_Pubblico_Roma.pdf) and the
[JSON export](dashboard/databricks/dashboard/Affidabilita_Trasporto_Pubblico_Roma.lvdash.json).
The 26 October 2026 exports show operational data up to the 08:57 feed and historical Spark
predictive pages from 2 October.

### Power BI

A bilingual IT/EN Power BI report of Rome Public Transport Reliability, viewable online without
sign-in, with five pages: Executive Overview, Network Reliability, Delay Propagation, Predictive
Monitoring, Model Performance. Import semantic model on Gold with a star schema and 303 DAX
measures; documented SQL/DAX reconciliation (292 checks: 290 PASS, 2 INFO, 0 FAIL); field-parameter localisation with one visual per chart. Validated snapshot
`e41aed67`: operational watermark 4 December 2026, 10:29; Gold refresh 10:51; historical Spark
predictive replay of 2 October. It is not real-time data: the snapshot is refreshed manually.

[Interactive dashboard](https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9) ·
[pages, model and reconciliation](dashboard/powerbi/README_EN.md). The Executive Overview is
shown [at the top](#explore-the-project).

## Documentation

Linked documents are written in Italian, with some sections in English.

| Document | Content |
| --- | --- |
| [PACE](docs/PACE.md) | Methodology, decisions, full results and deviations |
| [Architecture decisions](docs/ARCHITECTURE_DECISIONS.md) | ADRs, including the move to the scikit-learn runtime |
| [Ingestion audit](docs/INGESTION_AUDIT.md) | Audit columns, rollout and ingestion frequency |
| [Downstream rollout](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md) | Job, validated runs, benchmarks, Persist dispatch |
| [Scoring input](docs/CURRENT_SCORING.md) | 47-feature contract, leakage audit, E1/O1 pruning |
| [Service dates](docs/SERVICE_DATE_QUALITY.md) · [Silver 06](docs/SILVER_06_RECOVERY.md) | Data Quality, quarantine and recovery |
| [Model serving](docs/MODEL_SERVING.md) · [ML handoff](docs/OPERATIONAL_ML_HANDOFF.md) | Spark serving history and contract towards RMI |
| [Security](docs/SECURITY_HARDENING.md) · [Roadmap](docs/ROADMAP.md) | Repository hardening and historical plan |
| [Dashboard](dashboard/databricks/README.md) · [Power BI](dashboard/powerbi/README_EN.md) | Export provenance and Power BI layer |

The code is organised in `notebooks/` (Databricks pipeline), `contracts/` (operational ML
contract), `jobs/` (Job template), `tests/` and `scripts/` (local checks run in CI).

## Limitations

Future GTFS-Realtime observations are operational proxies and may be revised predictions;
missing positions, timetable changes and the service-day rollover limit their interpretation.
Eight service dates do not demonstrate long-term generalisation; the replay is not a new TEST
evaluation. Dashboard exports are static and dated. Databricks Free Edition has quotas and no
SLA: long-term reliability is not demonstrated.

## License and Data Attribution

Original source code is Open Source under the [Apache License 2.0](LICENSE).
Copyright 2026 Matteo Cavo.

Third-party components and public transport data remain under their applicable
upstream licenses. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for Roma
data attribution, licensing exceptions and the scope of the original work.
