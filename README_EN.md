# Rome Public Transport Reliability & Delay Prediction

[🇮🇹 Italiano](README.md) | **🇬🇧 English**

A Databricks lakehouse for analysing the reliability of Rome's public transport from the
official GTFS and GTFS-Realtime feeds: verifiable ingestion, temporal feature engineering,
historical delay modelling and documented BI outputs.

**Stack:** Databricks · Apache Spark / PySpark · Delta Lake · Unity Catalog · MLflow · Databricks SQL · Databricks AI/BI Dashboards · Python · SQL

## Positioning: RPT and Rome Mobility Intelligence

| Project | Role | Responsibilities |
| --- | --- | --- |
| **Rome Public Transport Reliability (RPT)**, this repository | Data Engineering, Lakehouse, Machine Learning research and Business Intelligence | GTFS/GTFS-RT ingestion, Bronze/Silver/Gold, Data Quality, feature engineering, data contracts, historical Spark training and evaluation, historical analytics, Databricks dashboard and Power BI layer |
| **[Rome Mobility Intelligence (RMI)](https://github.com/matteocavo/rome-mobility-intelligence)** | Linked public application | FastAPI/scikit-learn runtime, operational serving, prediction history and frontend ([public application](https://matteocavo.github.io/rome-mobility-intelligence/)) |

RPT provides the downstream data and contracts; RMI owns the operational scikit-learn model,
its artifacts, its evaluation and its version history. The two repositories have independent
development and versioning cycles. The Spark ML in this repository remains
**historical / experimental** and is not the operational runtime.

## Publication on dati.gov.it

Rome Public Transport Reliability is featured in the open data reuse showcase of
dati.gov.it, the Italian national open data portal managed by the Agency for Digital Italy (AgID).

- Type: Visualisation
- Theme: Transport
- Data source: Roma Servizi per la Mobilità
- Independent, open source project

[View the published entry on dati.gov.it](https://www.dati.gov.it/node/542)

The project is independent, and its inclusion in the showcase does not imply any institutional affiliation.

## Current status

Summary as of **8 December 2026**, based on the versioned evidence linked below. It is not an SLA
and makes no claim about data freshness at any later point in time.

- **Ingestion:** Databricks Job every **10 minutes** on the GTFS-Realtime feeds, unchanged
  ([ingestion audit](docs/INGESTION_AUDIT.md)).
- **Downstream Job** `1084265487272426`: hybrid incremental/full mode **every 3 hours**
  (since 28 November 2026), chain `06a → 06 → 07 → 08 → 13 → 14`. The `06a` preflight
  selects incremental or full mode and fails closed; implementation and initial validation
  completed, routine monitoring
  ([details](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#modalità-ibrida-incrementalfull-2728-novembre-2026)).
- **Persist dispatch via task 14:** after Gold succeeds, task `trigger_persist_14` triggers
  RMI's Persist workflow through `workflow_dispatch`. The former **GitHub cron for Persist has
  been removed**. First end-to-end cycle verified on 4 December 2026: 100 rows inserted,
  zero retries; this is a single successful outcome, not an SLA or proof of long-term
  reliability ([configuration, evidence and limitations](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#dispatch-persist-dopo-gold-4-dicembre-2026)).
- **Silver and Data Quality hardening completed:** quality gate on invalid service dates,
  reviewed quarantine with a cumulative ledger and a ≤ 0.001 gate, reviewed-snapshot recovery
  synchronised with production
  ([service dates](docs/SERVICE_DATE_QUALITY.md) · [Silver 06 recovery](docs/SILVER_06_RECOVERY.md)).
- **Notebook optimisations:** incremental execution of 06/07 with the hybrid preflight is
  implemented and validated in production (runs of 27–28 November). Key-based pruning of the
  scoring history windows (E1/O1, notebook `08_common_feature_preparation`) is merged but
  **not deployed**. The real-data benchmark is documented in
  [RPT issue #38](https://github.com/matteocavo/rome-public-transport-reliability/issues/38):
  Spark equivalence PASS on Silver `VERSION AS OF 277`, feed 1796084984 (3,911/3,911 rows,
  zero mismatching row groups, 47-feature contract unchanged); ABBA benchmark
  393.76 s → 281.05 s (−28.6%). Limitations: two runs per path on a single feed, uncontrolled
  cache noise, no production validation.
- **ML:** Spark models, metrics and replay remain **historical**. The operational
  scikit-learn model lives in RMI, with its own evaluation and limitations.
- **Power BI:** not completed. The status documented on main is *planned*
  ([Power BI layer](dashboard/powerbi/README.md)).
- **Gold Snapshot:** distribution of persistent Gold snapshots, handled in RMI, is prepared
  but **not active**.
- **In progress:** handling of stale scoring sources after empty overnight feeds
  ([RMI issue #93](https://github.com/matteocavo/rome-mobility-intelligence/issues/93))
  is under development and is not operational until it is validated in production.

**[Dashboard evidence and PDF](dashboard/databricks/README.md)** ·
[Architecture decisions](docs/ARCHITECTURE_DECISIONS.md) ·
[Methodology](docs/PACE.md) · [Limitations](#limitations)

Linked documents under `docs/` and `dashboard/` are written in Italian.

## Historical operational evidence

The records below are dated and describe their respective phases; they do not represent the
current status, which is summarised above.

The interactive Databricks dashboard requires authentication; the screenshots and the PDF in
the repository are dated static exports. They separate operational reliability data from
historical Spark predictions and do not demonstrate live ML inference, long-term
generalisation or adoption by the city's operators.

The dashboard export of 26 October 2026 (Gold refresh 10:27 Europe/Rome) records the
downstream Job as paused; the later runtime record below (feed 12:43 Europe/Rome on the
same day) records it as ACTIVE. See the
[downstream runtime evidence](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md); neither is an SLA
or a statement about current freshness.

**Runtime status after activation on 26 October 2026:** downstream Job `1084265487272426` **ACTIVE**, periodic trigger every **2 hours**, 06 → 07 → scoring input 08 → operational Gold 13. One automatic run and one equivalent manual run verified. Last validated batch: feed **1793015012 / 2026-10-26T12:43:32+01:00**, Silver observations v13, enrichment v13 (57,493,151 rows), scoring v9 (23,039 rows). Gold refresh **2026-10-26T12:43:28.368Z**, quality PASSED and dashboard_ready YES. The remaining Free quota cannot be verified; long-term sustainability and SLA not demonstrated. Ingestion 05 every 10 minutes unchanged; predictions and ML metrics remain historical. [Evidence and limitations](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md).

**Update of 28 November 2026:** Job in hybrid mode (3 hours, automatic incremental/full), initial validation concluded with GO, routine monitoring ([details](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#modalità-ibrida-incrementalfull-2728-novembre-2026)).

**Update of 4 December 2026:** hybrid chain `06a → 06 → 07 → 08 → 13`
with a final task `14` that triggers the GitHub Persist workflow of the RMI repository after
Gold succeeds. The GitHub cron for Persist has been removed; the Databricks cadence remains every 3 hours.
First cycle with verified dispatch and persistence: 100 rows inserted, zero retries.
This is a single successful outcome, not an SLA or proof of long-term reliability.
[Configuration, evidence and limitations](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#dispatch-persist-dopo-gold-4-dicembre-2026).

## Dashboard Preview

**Exports updated on 26 October 2026:** the full PDF and four screenshots are taken from the dashboard published in the light theme. Overview, Reliability and Propagation describe operational data up to the feed of **26 October 08:57 Europe/Rome**; Predictive, Model Performance and the predictive tiles of Overview remain historical Spark evidence from 2 October. No live ML inference is claimed. The PDF includes the Propagation label fix from [PR #9](https://github.com/matteocavo/rome-public-transport-reliability/pull/9), already published in the workspace and integrated into the JSON on main. [Provenance and checks](dashboard/databricks/README.md).

<p align="center">
  <img src="dashboard/databricks/screenshots/overview.png"
       alt="Executive Overview - Rome Public Transport Reliability"
       width="100%">
</p>

## Project goal

How much delay at the next stop is predictable? What is the probability of a delay ≥ 5 min? Which routes, stops and time bands show the greatest reliability problems?

The project addresses these questions by combining Data Engineering, temporal Feature Engineering, baseline comparison, ML evaluation, SQL analysis and BI. It is a portfolio project oriented towards the needs of local mobility operators; it does not imply operational adoption by Roma Capitale.

The [PACE methodology](docs/PACE.md) documents the design rationale, the decisions implemented, the results and the deviations from the initial plan.

## Architecture

```text
Official GTFS Static + GTFS-Realtime feeds
  → Databricks Bronze → Silver → observable features / offline labels
  → operational and analytical Gold, contracts versioned via Databricks SQL
Databricks orchestration:
  ingestion 05 every 10 minutes
  downstream every 3 hours: 06a preflight → 06 Silver → 07 enrichment
    → 08 scoring input → 13 operational Gold → 14 Persist dispatch
Rome Mobility Intelligence (separate repository):
  Persist → FastAPI / scikit-learn → prediction history → API → frontend
Spark ML / MLflow: historical research and reference, not the operational runtime
Databricks AI/BI dashboard / separate Power BI: curated analyses with explicit dates
```

Delta tables are governed through Unity Catalog. The dashboard queries Gold only. Ingestion runs every 10 minutes and the downstream Job every 3 hours in hybrid mode; execution evidence and Free limits are in the runtime report. The FastAPI/scikit-learn runtime, prediction history and frontend are implemented in [RMI](https://github.com/matteocavo/rome-mobility-intelligence), which documents their status and limitations. MLflow tracking and the Spark notebooks remain **historical / experimental ML**, kept as research and reference. Spark PipelineModel is not the operational runtime: the smoke test was blocked by the Spark Connect whitelist and classic compute is not available in the Free workspace. [ADR-001](docs/ARCHITECTURE_DECISIONS.md).

## Data sources

The official feeds of Roma Servizi per la Mobilità provide GTFS Static routes, trips, stops, timetables, calendars and shapes, as well as GTFS-Realtime Trip Updates, Vehicle Positions and Service Alerts. A Databricks Job ingests the feeds **every 10 minutes** and keeps the snapshots in a historical Delta archive. `rome_transport.bronze.ingestion_runs` records status and errors; subsequent runs continue after transient feed errors.

**PR2 — runtime rollout verified on 25 October 2026:** the nine additive audit columns were applied and notebooks 05, 07 and 99 were synchronised from merge `ae7f9ef`. The controlled manual run finished SUCCESS with three SOURCE SUCCESS and BATCH RUNNING/SUCCESS; existing Bronze schemas and payloads are preserved and historical duplicates did not grow. The 10-minute trigger was restored with an unchanged Job configuration; the first scheduled post-rollout run also finished SUCCESS. Notebook 07 was deployed but not executed; empty-feed, DIFFERENTIAL, same-snapshot retry and failure remain validated offline, with no fault injection in production. Details and the impact of the alert refresh in [INGESTION_AUDIT.md](docs/INGESTION_AUDIT.md).

The reference GTFS Static files are kept locally in `data/reference/gtfs_static/` and are ignored by Git because of their size. At runtime, static ingestion uses Unity Catalog volume paths in Databricks.

## Pipeline and notebook sequence

| Notebook | Implemented responsibility |
| --- | --- |
| 01–03 | Environment setup and GTFS Static processing in the Bronze/Silver layers |
| 04–05 | Realtime acquisition, scheduled collection and ingestion audit |
| 06a | Downstream mode preflight: fail-closed incremental/full selection |
| 06–07 | Realtime Silver, causal position matching and enrichment with timetables and alerts |
| 08 | Temporal, previous-stop, vehicle, spatial, alert and history features; current scoring input |
| 09 | Future next-stop labelling, provenance and label quality filter |
| 10 | Baseline comparison and regression/classification experiments |
| 11 | Validation tuning, final selection and TEST evaluation with frozen decisions |
| 12 | Historical registration attempt and batch replay; reference path |
| 12 common / 12a / 12b | Reference Spark implementation for persistence/inference; gate OFF, operational path superseded |
| 13 | Gold analytics, operational Gold, quality checks and refresh metadata |
| 14 | Dispatch of RMI's Persist workflow after Gold; canonical source in the [RMI repository](https://github.com/matteocavo/rome-mobility-intelligence/blob/1e0f116/databricks/14_trigger_persist_workflow.py) |
| 99 | Realtime pipeline health checks |

The main analytical stages are `rome_transport.silver.realtime_enriched_observations`, `rome_transport.features.next_stop_delay_features` and `rome_transport.features.next_stop_delay_labeled`. The downstream Job template is in [`jobs/downstream_hybrid_refresh.json`](jobs/downstream_hybrid_refresh.json).

## Data quality and leakage prevention

- Vehicle positions are matched with a **causal backward as-of** join on vehicle and trip: only positions earlier than or equal to the Trip Update timestamp are allowed, with a maximum age of **180 seconds**.
- Lags and rolling windows use previous stops within the same trip snapshot; historical aggregates use strictly earlier feed timestamps.
- `target_realized_next_stop_delay_seconds` uses the first valid later snapshot of the same trip, service date and target stop identified by ID/sequence, within **30 minutes**. Arrival delay takes priority; departure delay is used as a fallback when available.
- Future outcomes are used only as labels. `provisional_next_stop_delay_seconds`, present in the same snapshot, is reserved for audit; target and label provenance are excluded from model inputs and from operational predictive outputs.
- Evaluation uses chronological groups of distinct timestamps, with an indicative **70/15/15** train / validation / test split. Preprocessing is fitted on train; labels whose availability crosses the boundary with the next partition are excluded from the earlier partition.
- Models, hyperparameters and decision thresholds are selected on validation and frozen before the final TEST evaluation. Class imbalance is assessed through precision, recall, F1 and PR-AUC of the positive class, alongside accuracy.

### Realised label quality filter

The extended dataset analysed on 2 October contained **10,007,020 labelled rows before the final quality filter**. The diagnostic counts were cumulative:

| Absolute realised delay | Rows |
| --- | ---: |
| > 1 hour | 104,719 |
| > 2 hours | 39,008 |
| > 4 hours | 33,850 |
| > 12 hours | 31,317 |

The **31,317 labels beyond ±12 hours represent about 0.31%** of the 10,007,020 realised labels. Of these, **31,249 fell within feed hours between 21:00 and 03:59**: about **99.8% of the >12-hour group alone**. Only **36.3%** of that group already exceeded ±12 hours in the provisional GTFS-RT target.

This concentration supports interpreting them as artefacts of the midnight rollover, GTFS service-day handling and feed timing, rather than plausible operational delays at the next stop. The training inclusion rule is:

```python
MAX_PLAUSIBLE_ABS_REALIZED_DELAY_SECONDS = 43200
```

```sql
ABS(target_realized_next_stop_delay_seconds) <= 43200
```

This is an **evidence-based quality rule**, not arbitrary outlier removal, winsorisation, clipping or model-driven filtering. Delays beyond 1, 2 or 4 hours remain admissible within ±12 hours. Excluded labels are not altered or artificially corrected; provisional targets remain unchanged.

The filter preserves severe but plausible delays and prevents artefacts of about 24–29 hours from distorting MAE, RMSE, the target mean and regression training. The threshold and evidence make the decision reproducible and verifiable: they do not imply that all overnight data are invalid, nor that ±12 hours is a statistically optimal or universally valid threshold for GTFS. The filter is applied: **10,007,020 - 31,317 = 9,975,703 final labelled observations**.

## Final labelled dataset

`rome_transport.features.next_stop_delay_labeled` contains **9,975,703 observations after the quality filter**.

| Coverage | Final value |
| --- | ---: |
| Realtime snapshots | 964 |
| Service dates | 8 |
| Routes | 412 |
| Trips | 82,936 |
| Vehicles | 2,157 |

Counts refer to observations: repeated snapshots can produce several rows for the same trip and stop. Coverage concerns the labelled feeds, not the whole scheduled service nor passenger-weighted reliability.

## Historical Machine Learning results

### Regression: Persistence

The approach that was most robust on validation was kept: predict `current_arrival_delay_seconds`, using **−71 seconds**, the train median, as the substitute value when the value is missing. More complex regression models did not deliver a sufficient improvement; no superiority over Persistence is claimed.

| Final TEST metric | Value |
| --- | ---: |
| MAE | 136.9818 seconds |
| RMSE | 401.8525 seconds |
| R² | 0.6940 |
| WAPE | 0.3293 |

### Historical classification: RandomForestClassifier

Frozen configuration: `numTrees=100`, `maxDepth=10`, `minInstancesPerNode=5`, `featureSubsetStrategy="sqrt"`, `maxBins=32`, `seed=42`.

```python
predicted_major_delay_flag = major_delay_probability > 0.45
```

The comparison is **strictly greater than**: the threshold was fixed before the final TEST evaluation.

| Final TEST metric | Value |
| --- | ---: |
| Accuracy | 0.9401 |
| Precision | 0.8450 |
| Recall | 0.8123 |
| F1 | 0.8283 |
| ROC-AUC | 0.9690 |
| PR-AUC | 0.9063 |

**Historical reference TEST metrics:** frozen Spark results, not the performance of RMI's operational scikit-learn model, which has its own evaluation and threshold. `historical_model_threshold = 0.45`. No automatic Spark RF → sklearn RF conversion or hyperparameter equivalence is assumed.

### Semantic contract: Delay ≥ 5 min

The canonical event `next_stop_delay_ge_300s` denotes the **GTFS-Realtime proxy for a next-stop delay >=300 seconds**. Its display label is **Ritardo ≥ 5 min** (Delay ≥ 5 min), or **Ritardo alla fermata successiva ≥ 5 min** (Next-stop delay ≥ 5 min). `target_realized_major_delay_flag` equals 1 when `target_realized_next_stop_delay_seconds >= 300`; `major_delay_probability` is the probability of this event. The proxy is a future feed observation, not a certified arrival.

| Delay band | Range in seconds |
| --- | --- |
| In Anticipo / Early (`early`) | `< -60` |
| Regolare / On time (`on_time`) | `[-60, 180)` |
| Moderato / Moderate (`moderate_delay`) | `[180, 300)` |
| Ritardo ≥ 5 min / Delay ≥ 5 min (`major_delay`) | `>= 300` |

The historical probability bands are: Basso (Low) `p < 0.20`, Medio (Medium) `0.20 <= p <= 0.45`, Alto (High) `0.45 < p < 0.80`, Critico (Critical) `p >= 0.80`. The historical Spark flag uses **strictly `p > 0.45`**: at `p = 0.45` it stays negative. The ≥300-second target is unchanged; the threshold and calibration of the operational model are validated separately in RMI.

`current_status` is the GTFS vehicle status, not a delay severity band. `is_currently_delayed_flag` denotes `current_arrival_delay_seconds > 60`: it is a feature distinct from the ML target. Persistence keeps the current delay, with a **−71 seconds** fallback for NULL/NaN. Technical columns, formulas and results remain unchanged.

**PR3 - runtime rollout validated on 25 October 2026:** helpers and notebook 08/scoring deployed from merge `c343f1e`. Spark old/new parity PASS on a deterministic scope; staging table `rome_transport.features.next_stop_delay_scoring` created in Delta v0 with 24,797 rows and an unchanged contract (42 numeric + 5 categorical). No model training or scoring was run. The source is Silver v8, last snapshot of 2 October: staging of the latest available input, not a fresh current feed. Controlled overwrite, default gate still disabled, no prediction history. [Runtime evidence, missing values and limitations](docs/CURRENT_SCORING.md).

**PR4 - Spark reference implementation:** `12a_fit_persist_final_classifier`, `12b_score_current_input` and helpers preserve the design of full persistence and separate inference, with the gate OFF. The rollout verified MLflow tracking, but the Spark ML smoke test failed before the fit; the request for Dedicated compute was refused. No operational PR4 artifact was persisted or reloaded. The operational path is external, in RMI. [Status and technical history](docs/MODEL_SERVING.md).

## Batch scoring and registration

`rome_transport.ml.next_stop_delay_predictions` contains the last scored snapshot: **17,177 rows**, **2,831** predictions with a positive flag and a predicted delay ≥ 5 min share of **0.16481**, applying the strict comparison `probability > 0.45`.

| Delay ≥ 5 min probability summary | Value |
| --- | ---: |
| Mean | 0.17923 |
| P90 | 0.86189 |
| P95 | 0.91219 |
| P99 | 0.95041 |

The verified batch is `historical_latest_snapshot_replay`: scoring of the 2 October 2026 snapshot from labelled dataset v8, run on 3 October with overlap with the refit data. Labels are excluded from model inputs, but the population derives from the labelled dataset; it is neither label-independent current scoring nor a live API. A single batch demonstrates neither a predictive trend nor new performance on unseen data.

MLflow tracking, selection and historical replay are complete. The historical status `DEFERRED_SERVERLESS_LIMITATION` is preserved: no Spark registration in production succeeded. RMI's FastAPI/scikit-learn runtime owns its own artifacts and does not depend on UC model registration. The existing replay is not modified.

## Gold analytical layer

The operational Gold release passed its checks. The new `ops_` fields describe the delays reported at the observed stop, with rates computed over available values. The unprefixed historical columns, including `major_delay_count/rate`, keep the future ≥300-second proxy and the reference values. They are not directly comparable metrics: population, outcome and denominator differ. [Definitions and counts](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md).

| Table in `rome_transport.gold` | Purpose and granularity |
| --- | --- |
| `executive_overview` | Network KPIs and summary of the latest predictions; one row |
| `route_reliability` | Reliability by route |
| `stop_reliability` | Reliability in the context of the current stop |
| `temporal_reliability` | Service date, day of week and feed hour |
| `delay_propagation` | Combinations of current and previous delay bands |
| `predictive_operations` | Scoring-observation granularity, without future labels |
| `model_performance` | Frozen results by task, dataset and metric |
| `analytics_refresh_metadata` | Source versions and refresh audit |

In the historical release, rankings required at least **1,000 observations** per route (**354 eligible routes**) and **500** per stop (**5,172 eligible stops**). The operational path recomputes rankings with at least 1,000 known delays per route and 500 per stop, without reusing historical counts.

## Historical analytical results for the future proxy

The historical aggregates cover **9,975,703 observations**: mean delay **24.7172 seconds**, median **−71 seconds**, P90 **644 seconds**, P95 **1,198 seconds** and P99 **3,102 seconds**. The reported count of delays ≥ 5 min is **1,878,569**, a share of **0.18831**, for the next-stop ≥300-second proxy.

Shares by time band are: Night **0.06551**, Morning **0.15457**, Midday **0.18944**, Evening peak **0.20327** and Evening **0.25224**. At 20:00 the share reaches **0.30286**; on weekdays and at weekends it is **0.18574** and **0.19748** respectively.

When the current stop is already classified as delay ≥ 5 min, the frequency of delay ≥ 5 min at the next stop is **0.88714**, over about **1.64 million observations**, with a median next-stop delay of **740 seconds**. In the transition from an On time previous stop to a Delay ≥ 5 min current stop, the frequency is **0.51389**. These are descriptive propagation associations under the recorded bands, not universal causal effects. Current/previous bands use the same −60/180/300-second boundaries.

## Dashboard

**Rome Public Transport Reliability**, with the Italian title **Affidabilità del Trasporto Pubblico di Roma**, is implemented and validated in Databricks, with SQL datasets sourced exclusively from Gold. Its five pages are:

1. Panoramica Esecutiva (Executive Overview)
2. Affidabilità della Rete (Network Reliability)
3. Propagazione dei Ritardi (Delay Propagation)
4. Monitoraggio Predittivo (Predictive Monitoring)
5. Prestazioni del Modello (Model Performance)

### Analysis previews

The Executive Overview is shown at the top; three further dashboard pages follow.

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

The Italian interface is an intentional choice, consistent with the operational context of Rome's public mobility. The risk bands in the JSON match the Gold field `risk_band`: Basso p<0.20, Medio 0.20<=p<=0.45, Alto 0.45<p<0.80, Critico p>=0.80. They are probability bands for the ≥5 min event, distinct from severity in seconds and from the binary decision.

The dashboard is published **inside Databricks and requires authentication**: it is not anonymously accessible and is not a public dashboard for recruiters. This is a distribution limitation of the portfolio. The repository contains the [dashboard JSON export](dashboard/databricks/dashboard/Affidabilita_Trasporto_Pubblico_Roma.lvdash.json) and the [full dashboard PDF](dashboard/databricks/pdf/Affidabilita_Trasporto_Pubblico_Roma.pdf), which can be viewed without access to Databricks. The PDF includes the five pages in the order listed above and is a static export, not a live dashboard. The [Power BI presentation layer](dashboard/powerbi/README.md) is separate and not completed.

## Repository structure

```text
README.md      [Italian, primary version]
README_EN.md   [English]
LICENSE
THIRD_PARTY_NOTICES.md
.gitignore
contracts/
  operational_ml.json
  operational_ml.py
dashboard/
  databricks/
    README.md  [provenance and verification of the published exports]
    dashboard/
      Affidabilita_Trasporto_Pubblico_Roma.lvdash.json
    pdf/
      Affidabilita_Trasporto_Pubblico_Roma.pdf
    screenshots/
      overview.png
      propagation.png
      predictive.png
      model-performance.png
  powerbi/
    README.md
    report/
    screenshots/
data/
  reference/
    gtfs_static/  [local source files ignored by Git]
docs/
  PACE.md
  ARCHITECTURE_DECISIONS.md
  OPERATIONAL_ML_HANDOFF.md
  ROADMAP.md
  CURRENT_SCORING.md
  MODEL_SERVING.md
  INGESTION_AUDIT.md
  DOWNSTREAM_RUNTIME_ROLLOUT.md
  SERVICE_DATE_QUALITY.md
  SILVER_06_RECOVERY.md
  SECURITY_HARDENING.md
jobs/
  downstream_hybrid_refresh.json
notebooks/
  01_environment_setup.sql
  02_gtfs_static_bronze_ingestion.py
  03_gtfs_static_silver.py
  04_gtfs_realtime_ingestion.py
  05_gtfs_realtime_pipeline.py
  06_gtfs_realtime_silver.py
  06a_downstream_mode_preflight.py
  07_gtfs_realtime_enrichment.py
  08_feature_engineering.py
  08_common_feature_preparation.py
  08_current_scoring_dataset.py
  09_target_labeling.py
  10_model_training.py
  11_model_tuning_and_selection.py
  12_model_registration_and_scoring.py
  12_common_persisted_classifier.py
  12a_fit_persist_final_classifier.py
  12b_score_current_input.py
  13_current_operational_analytics.py
  13_gold_analytics.py
  99_realtime_pipeline_health_check.sql
scripts/
  check_repository.py
tests/
```

Git does not version empty directories. Local editor workspace settings are ignored and do not appear in the published structure.

## Limitations

Future GTFS-Realtime observations are operational proxies and may still be revised predictions. Missing or stale positions, timetable changes and service-day rollover anomalies limit interpretation. The ±12-hour filter addresses diagnosed artefacts: it is not a universal GTFS threshold and does not automatically invalidate overnight data.

Eight service dates do not demonstrate long-term or city-wide generalisation. Feed timestamps alone do not prove availability at ingestion time; the replay is not a new TEST evaluation. The dashboard requires authentication. The PDF and screenshots are static exports of 26 October, with an explicit operational watermark and historical model scope; they do not prove continuous refresh or operational ML deployment. Free Edition has quotas and no SLA.

## Future work

This repository keeps ingestion, the lakehouse, contracts, analytics, Gold and freshness metadata, with a development cycle independent of RMI's application versioning. Open or planned work, with no guaranteed completion dates:

- routine monitoring of the downstream Job: Free sustainability, freshness, deletion vectors and external OPTIMIZE operations;
- handling of stale scoring sources after empty overnight feeds ([RMI issue #93](https://github.com/matteocavo/rome-mobility-intelligence/issues/93)), until validated in production;
- rotation of the PAT dedicated to the Persist dispatch before it expires;
- deployment decision and production validation of E1/O1 pruning, whose real-data benchmark is already complete ([RPT issue #38](https://github.com/matteocavo/rome-public-transport-reliability/issues/38)), subject to authorisation;
- activation of the Gold Snapshot distribution, currently prepared but not active;
- completion of the separate Power BI layer;
- keeping the dashboard exports aligned with subsequent dashboard releases.

Inference, prediction history, serving/API, frontend and application orchestration evolve in [Rome Mobility Intelligence](https://github.com/matteocavo/rome-mobility-intelligence). The [operational roadmap](docs/ROADMAP.md) keeps the original A–K plan and its decisions as a historical reference.

## Project status

**Implemented and historically validated:** Bronze/Silver, causal position matching, Feature Engineering, future labelling and quality filter, MLflow experiments, validation-based selection, frozen TEST, batch replay, Gold, SQL and AI/BI dashboard. PDF and four screenshots realigned with the dashboard published on 26 October, with operational and historical model scopes kept separate.

**Operational, with initial validation and routine monitoring:** scheduled ingestion every 10 minutes; downstream Job ACTIVE every 3 hours in hybrid incremental/full mode (initial validation of 28 November); Persist dispatch after Gold via task 14 (first cycle verified on 4 December); Silver and Data Quality hardening. Verified runs and observation limits are reported above.

**Superseded path:** Spark ML deployment, kept as a historical/reference implementation; the operational FastAPI/scikit-learn runtime lives in RMI.

**Not active or not completed:** Gold Snapshot (prepared, not active), RMI activity #93 (in progress), Power BI (not completed). No live inference from this repository, no operational Spark model and no city adoption are claimed.

## License and Data Attribution

Original source code is Open Source under the [Apache License 2.0](LICENSE).
Copyright 2026 Matteo Cavo.

Third-party components and public transport data remain under their applicable
upstream licenses. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for Roma
data attribution, licensing exceptions and the scope of the original work.
