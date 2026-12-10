# Rome Public Transport Reliability & Delay Prediction

**🇮🇹 Italiano** | [🇬🇧 English](README_EN.md)

Lakehouse Databricks che misura l'affidabilità del trasporto pubblico di Roma dai feed ufficiali
GTFS e GTFS-Realtime: ingestion verificabile, Data Quality esplicita, feature engineering
temporale con controlli contro il leakage, modellazione storica dei ritardi e dashboard BI su Gold.

**Stack:** Databricks · Apache Spark / PySpark · Delta Lake · Unity Catalog · MLflow · Databricks SQL · Databricks AI/BI Dashboards · Power BI · DAX · Python · SQL

> **Pubblicato su dati.gov.it**, nella vetrina nazionale dei casi di riutilizzo degli open data
> gestita da AgID: Visualizzazione · Trasporti · fonte Roma Servizi per la Mobilità.
> [Consulta la scheda](https://www.dati.gov.it/node/542). Progetto indipendente e open source:
> la presenza nella vetrina non implica un'affiliazione istituzionale.

## Esplora il progetto

- **[Apri la dashboard interattiva Power BI](https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9)**: report bilingue IT/EN su snapshot Gold
  validato, consultabile senza autenticazione · [documentazione Power BI](dashboard/powerbi/README.md)
- **Dashboard Databricks AI/BI**: [PDF completo](dashboard/databricks/pdf/Affidabilita_Trasporto_Pubblico_Roma.pdf) · [documentazione Databricks](dashboard/databricks/README.md);
  la versione interattiva richiede autenticazione Databricks
- **Rome Mobility Intelligence**: [applicazione pubblica](https://matteocavo.github.io/rome-mobility-intelligence/)
  · [repository](https://github.com/matteocavo/rome-mobility-intelligence)

<table>
  <tr>
    <td width="50%" align="center" valign="top">
      <img src="dashboard/powerbi/screenshots/p1_executive_overview_it.png"
           alt="Panoramica esecutiva - dashboard Power BI" width="100%">
      <br>
      <em>Power BI · Panoramica esecutiva, snapshot Gold del 4 dicembre 2026.</em>
      <br>
      <a href="https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9">Dashboard interattiva</a> ·
      <a href="dashboard/powerbi/README.md">documentazione</a>
    </td>
    <td width="50%" align="center" valign="top">
      <img src="dashboard/databricks/screenshots/overview.png"
           alt="Panoramica Esecutiva - dashboard Databricks AI/BI" width="100%">
      <br>
      <em>Databricks AI/BI · Panoramica Esecutiva, export statico del 26 ottobre 2026.</em>
      <br>
      <a href="dashboard/databricks/pdf/Affidabilita_Trasporto_Pubblico_Roma.pdf">PDF completo</a> ·
      <a href="dashboard/databricks/README.md">documentazione</a> ·
      versione interattiva con autenticazione Databricks
    </td>
  </tr>
</table>

## Risultati principali

| Area | Risultato |
| --- | --- |
| Dataset etichettato | **9.975.703** osservazioni dopo il filtro di qualità, 412 linee, 82.936 corse, 8 date di servizio |
| Data Quality | **31.317** etichette (0,31%) escluse con una regola documentata di ±12 ore; il 99,8% ricadeva tra le 21:00 e le 03:59 |
| Classificazione ritardo ≥ 5 min | RandomForest, TEST: **F1 0,8283**, **PR-AUC 0,9063**, ROC-AUC 0,9690 |
| Regressione | Persistence, TEST: **MAE 136,98 s**, R² 0,6940; i modelli più complessi non l'hanno superata in validazione |
| Propagazione | Con fermata corrente già in ritardo ≥ 5 min, la successiva lo è nell'**88,7%** dei casi |
| Fasce orarie | Quota di ritardo ≥ 5 min dal **6,6%** di notte al **25,2%** di sera, picco del **30,3%** alle ore 20 |
| Runtime | Ingestion pianificata ogni 20 minuti e refresh downstream ibrido pianificato ogni 3 ore, verso un Gold operativo con controlli di qualità |

Le metriche ML sono **risultati Spark storici** su TEST congelato, non prestazioni del modello
operativo. I risultati analitici sono associazioni descrittive, non effetti causali.

## RPT e Rome Mobility Intelligence

| Progetto | Ruolo | Responsabilità |
| --- | --- | --- |
| **Rome Public Transport Reliability (RPT)**, questo repository | Data Engineering, Lakehouse, ricerca ML e Business Intelligence | Ingestion GTFS/GTFS-RT, Bronze/Silver/Gold, Data Quality, feature engineering, contratti dati, training e valutazione Spark storici, analisi storiche, dashboard Databricks e livello Power BI |
| **[Rome Mobility Intelligence (RMI)](https://github.com/matteocavo/rome-mobility-intelligence)** | Applicazione pubblica collegata | Runtime FastAPI/scikit-learn, serving operativo, prediction history e frontend ([applicazione pubblica](https://matteocavo.github.io/rome-mobility-intelligence/)) |

RPT fornisce dati e contratti a valle; RMI possiede il modello operativo scikit-learn, i suoi
artifact, la sua valutazione e il suo versionamento. I due repository hanno cicli di sviluppo e
versionamento indipendenti. Il ML Spark di questo repository resta **storico / sperimentale** e
non è il runtime operativo.

## Obiettivo

Quanto ritardo è prevedibile alla fermata successiva? Qual è la probabilità di un ritardo ≥ 5 min?
Quali linee, fermate e fasce orarie presentano i maggiori problemi di affidabilità?

Il progetto risponde integrando Data Engineering, feature engineering temporale, confronto con
baseline, valutazione ML, analisi SQL e BI. È un progetto di portfolio orientato alle esigenze
degli operatori della mobilità locale; non implica un'adozione operativa da parte di Roma Capitale.
La [metodologia PACE](docs/PACE.md) documenta motivazioni, decisioni, risultati e scostamenti dal
piano iniziale.

## Architettura

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/architecture/rpt-architecture-it-dark.svg">
  <img src="docs/images/architecture/rpt-architecture-it-light.svg" width="640" alt="Architettura RPT: GTFS, lakehouse Bronze/Silver/Gold, ML storico, BI e integrazione con RMI">
</picture>
</p>

Diagramma dettagliato di notebook, Job e flussi: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

GTFS Static segue un percorso separato (notebook 01–03) e arricchisce i dati realtime nel
notebook 07; il notebook 05 acquisisce soltanto i feed GTFS-Realtime. I notebook 06a–14 compongono
il Job downstream, con un run alla volta e dipendenze ALL_SUCCESS
([template](jobs/downstream_hybrid_refresh.json)). Verso RMI i flussi sono due e distinti: il
backend RMI legge l'input di scoring con query SQL in sola lettura, mentre il task 14 si limita ad
avviare il workflow Persist tramite `workflow_dispatch`, senza trasferire dati. La linea
tratteggiata indica il riferimento storico del ML Spark. Le tabelle Delta sono governate da Unity
Catalog e la dashboard interroga solo Gold. Il runtime operativo è scikit-learn in RMI, non Spark
PipelineModel ([ADR-001](docs/ARCHITECTURE_DECISIONS.md)).

## Stato del progetto

Sintesi al **10 dicembre 2026**, basata sulle evidenze versionate citate. Non è uno SLA né una
dichiarazione sulla freschezza dei dati in un momento successivo. Le frequenze indicate descrivono
la configurazione pianificata dei Job, non garantiscono la continuità delle esecuzioni.

| Componente | Stato | Evidenze |
| --- | --- | --- |
| Lakehouse, feature, etichette, training, TEST, replay, Gold, dashboard | Implementati e validati storicamente | [PACE](docs/PACE.md) |
| Ingestion GTFS-Realtime | Operativa, pianificata ogni **20 minuti** (10 minuti fino a novembre 2026) | [Audit ingestion](docs/INGESTION_AUDIT.md#frequenza-di-ingestion) |
| Job downstream `06a → 06 → 07 → 08 → 13 → 14` | Operativo, pianificato ogni 3 ore in modalità ibrida incremental/full; validazione iniziale del 28 novembre, monitoraggio ordinario | [Rollout downstream](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#modalità-ibrida-incrementalfull-2728-novembre-2026) |
| Dispatch Persist verso RMI (task 14) | Attivo dal 4 dicembre; primo ciclo verificato, affidabilità di lungo periodo non dimostrata | [Configurazione e limiti](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#dispatch-persist-dopo-gold-4-dicembre-2026) |
| Hardening Silver e Data Quality | Completato: gate sulle service date, quarantena con ledger (gate ≤ 0,001), recovery | [Service date](docs/SERVICE_DATE_QUALITY.md) · [Silver 06](docs/SILVER_06_RECOVERY.md) |
| Protezione da sorgenti di scoring stale (task 08/14) | Distribuita il 9 dicembre: notebook 08 e 14 corretti, incluso l'`OPTIMIZE` automatico; validazione operativa di sette notti **in corso** | [RMI #93](https://github.com/matteocavo/rome-mobility-intelligence/issues/93) |
| Pruning per chiave E1/O1 (notebook 08) | Mergiato, benchmark reale −28,6%, **non distribuito** | [RPT #38](https://github.com/matteocavo/rome-public-transport-reliability/issues/38) · [dettagli](docs/CURRENT_SCORING.md#pruning-per-chiave-e1o1-rpt-38) |
| Gold Snapshot (gestito in RMI) | Preparato, **non attivo** | [RMI](https://github.com/matteocavo/rome-mobility-intelligence) |
| Power BI | Report bilingue pubblicato online su snapshot Gold validato del 4 dicembre 2026, aggiornamento manuale; sorgenti del report privati | [Dashboard interattiva](https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9) · [Livello Power BI](dashboard/powerbi/README.md) |
| Deployment Spark ML | Sostituito dal runtime scikit-learn di RMI; conservato come riferimento | [Model serving](docs/MODEL_SERVING.md) |

Prossimi passi, senza date garantite: sostenibilità sul piano Free, validazione di RMI #93,
deployment di E1/O1, Gold Snapshot e rotazione del PAT di dispatch. La
[roadmap](docs/ROADMAP.md) conserva il piano originale A–K.

## Fonti dei dati

Roma Servizi per la Mobilità pubblica GTFS Static (linee, corse, fermate, orari, calendari,
tracciati) e GTFS-Realtime (Trip Updates, Vehicle Positions, Service Alerts). Le snapshot sono
archiviate in Delta e `rome_transport.bronze.ingestion_runs` ne registra stato ed errori. I file
GTFS Static non sono versionati per dimensione: in Databricks sono letti dai volumi Unity Catalog.

## Pipeline

| Notebook | Responsabilità |
| --- | --- |
| 01–03 | Configurazione dell'ambiente e GTFS Static in Bronze/Silver |
| 04–05 | Acquisizione realtime, raccolta pianificata e audit dell'ingestion |
| 06a | Preflight downstream: scelta incremental/full fail-closed |
| 06–07 | Silver realtime, associazione causale delle posizioni, arricchimento con orari e avvisi |
| 08 | Feature temporali, di fermata, veicolo, spaziali, avvisi e storico; input di scoring corrente |
| 09 | Etichettatura della fermata successiva, provenienza e filtro di qualità |
| 10–11 | Baseline, esperimenti, tuning su validation e valutazione TEST a decisioni congelate |
| 12, 12a, 12b | Replay e persistenza/inference Spark di riferimento; gate OFF, percorso sostituito |
| 13 | Gold analitico e operativo, controlli di qualità e metadati di aggiornamento |
| 14 | Dispatch del workflow Persist di RMI ([sorgente canonico](https://github.com/matteocavo/rome-mobility-intelligence/blob/1e0f116/databricks/14_trigger_persist_workflow.py)) |
| 99 | Health check della pipeline realtime |

Tabelle principali: `rome_transport.silver.realtime_enriched_observations`,
`rome_transport.features.next_stop_delay_features`, `rome_transport.features.next_stop_delay_labeled`.

## Qualità dei dati e controlli contro il leakage

Controlli implementati per limitare il rischio di leakage temporale:

- Posizioni dei veicoli associate con un join **causal backward as-of** su veicolo e corsa: solo
  posizioni non successive al Trip Update, con anzianità massima di **180 secondi**.
- Lag e finestre usano fermate precedenti della stessa snapshot; gli aggregati storici usano
  timestamp del feed strettamente precedenti.
- Il target usa la prima snapshot successiva valida della stessa corsa, data di servizio e fermata,
  entro **30 minuti**. Gli esiti futuri sono solo etichette, esclusi da input e output operativi.
- Split cronologico circa **70/15/15**, preprocessing stimato sul train, etichette a cavallo dei
  confini escluse. Modelli e soglie scelti su validation e congelati prima del TEST.

### Filtro di qualità delle etichette

Prima del filtro finale il dataset del 2 ottobre conteneva **10.007.020** etichette. Conteggi cumulativi:

| Ritardo realizzato in valore assoluto | Righe |
| --- | ---: |
| > 1 ora | 104.719 |
| > 2 ore | 39.008 |
| > 4 ore | 33.850 |
| > 12 ore | 31.317 |

Le 31.317 etichette oltre ±12 ore (0,31%) ricadevano per il **99,8%** tra le 21:00 e le 03:59 e
solo il 36,3% superava già ±12 ore nel target provvisorio. La concentrazione supporta
l'interpretazione come artefatti legati al passaggio della mezzanotte, al giorno di servizio GTFS
e alla temporizzazione dei feed, più che come ritardi operativi plausibili; non implica che tutti
i dati notturni siano invalidi. Regola di inclusione:

```sql
ABS(target_realized_next_stop_delay_seconds) <= 43200  -- MAX_PLAUSIBLE_ABS_REALIZED_DELAY_SECONDS
```

È una **regola di qualità fondata su evidenze**, non rimozione arbitraria di outlier o clipping:
i ritardi oltre 1, 2 o 4 ore restano ammessi, le etichette escluse non sono corrette e ±12 ore non
è una soglia GTFS universale. Risultato: **9.975.703** osservazioni in
`rome_transport.features.next_stop_delay_labeled`.

| Copertura | Valore |
| --- | ---: |
| Snapshot realtime | 964 |
| Date di servizio | 8 |
| Linee | 412 |
| Corse | 82.936 |
| Veicoli | 2.157 |

Conteggi per osservazione sui feed etichettati, non sull'intero servizio programmato.

## Risultati storici di Machine Learning

**Regressione: Persistence**, cioè `current_arrival_delay_seconds` con fallback **−71 secondi**
(mediana del train). I modelli più complessi non l'hanno migliorata a sufficienza in validazione.

| Metrica TEST | Valore |
| --- | ---: |
| MAE | 136.9818 s |
| RMSE | 401.8525 s |
| R² | 0.6940 |
| WAPE | 0.3293 |

**Classificazione: RandomForestClassifier** (`numTrees=100`, `maxDepth=10`,
`minInstancesPerNode=5`, `featureSubsetStrategy="sqrt"`, `maxBins=32`, `seed=42`), con
`predicted_major_delay_flag = major_delay_probability > 0.45`. Il confronto è strettamente
maggiore e la soglia è stata fissata prima del TEST.

| Metrica TEST | Valore |
| --- | ---: |
| Accuracy | 0.9401 |
| Precision | 0.8450 |
| Recall | 0.8123 |
| F1 | 0.8283 |
| ROC-AUC | 0.9690 |
| PR-AUC | 0.9063 |

Risultati Spark congelati, non prestazioni del modello scikit-learn di RMI, che ha valutazione e
soglia proprie.

### Contratto semantico: Ritardo ≥ 5 min

`next_stop_delay_ge_300s` è il **proxy GTFS-Realtime del ritardo alla fermata successiva
≥ 300 secondi**, osservato in un feed futuro e non come arrivo certificato;
`major_delay_probability` ne è la probabilità.

| Fascia di ritardo | Secondi |
| --- | --- |
| In Anticipo (`early`) | `< -60` |
| Regolare (`on_time`) | `[-60, 180)` |
| Moderato (`moderate_delay`) | `[180, 300)` |
| Ritardo ≥ 5 min (`major_delay`) | `>= 300` |

Fasce di probabilità (`risk_band`): Basso `p < 0.20`, Medio `0.20 <= p <= 0.45`, Alto
`0.45 < p < 0.80`, Critico `p >= 0.80`. `is_currently_delayed_flag` (`> 60` s) è una feature,
distinta dal target.

Il replay `historical_latest_snapshot_replay` (2 ottobre, 17.177 righe, quota prevista 0.16481)
riusa la popolazione etichettata: non è scoring corrente né un'API live, e nessuna registrazione
Spark in produzione è riuscita ([model serving](docs/MODEL_SERVING.md)).

## Livello analitico Gold

| Tabella in `rome_transport.gold` | Finalità e granularità |
| --- | --- |
| `executive_overview` | KPI di rete e sintesi delle ultime previsioni; una riga |
| `route_reliability` | Affidabilità per linea |
| `stop_reliability` | Affidabilità nel contesto della fermata corrente |
| `temporal_reliability` | Data di servizio, giorno della settimana e ora del feed |
| `delay_propagation` | Combinazioni delle fasce di ritardo corrente e precedente |
| `predictive_operations` | Osservazioni di scoring, senza etichette future |
| `model_performance` | Risultati congelati per task, dataset e metrica |
| `analytics_refresh_metadata` | Versioni delle sorgenti e audit dell'aggiornamento |

I campi `ops_` descrivono i ritardi alla fermata osservata; le colonne storiche senza prefisso
mantengono il proxy futuro ≥ 300 secondi, con popolazione e denominatore diversi. I ranking
richiedono almeno 1.000 osservazioni per linea e 500 per fermata
([definizioni](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md#gold-operativo-e-riferimenti-storici-separati)).

**Proxy futuro, 9.975.703 osservazioni:** media 24,7 s, mediana −71 s, P95 1.198 s, P99 3.102 s,
quota ≥ 5 min **0.18831** (feriali 0.18574, weekend 0.19748; dalla Notte 0.06551 alla Sera
0.25224, picco 0.30286 alle 20). Con fermata corrente già ≥ 5 min la successiva lo è nello
**0.88714** dei casi (circa 1,64 milioni di osservazioni); da Regolare a ≥ 5 min nello 0.51389.
Risultati completi in [PACE](docs/PACE.md).

## Dashboard

**Affidabilità del Trasporto Pubblico di Roma** è una dashboard Databricks AI/BI su dataset
solo Gold, in cinque pagine: Panoramica Esecutiva, Affidabilità della Rete, Propagazione dei
Ritardi, Monitoraggio Predittivo, Prestazioni del Modello.

<p align="center">
  <img src="dashboard/databricks/screenshots/propagation.png"
       alt="Propagazione dei Ritardi"
       width="100%">
  <br>
  <em>Quote delle transizioni tra stime di ritardo nella stessa snapshot</em>
</p>

<p align="center">
  <img src="dashboard/databricks/screenshots/predictive.png"
       alt="Monitoraggio Predittivo"
       width="100%">
  <br>
  <em>Replay predittivo Spark storico del 2 ottobre 2026; non inference live</em>
</p>

<p align="center">
  <img src="dashboard/databricks/screenshots/model-performance.png"
       alt="Prestazioni del Modello"
       width="100%">
  <br>
  <em>Metriche TEST storiche Spark/Persistence; il modello operativo scikit-learn è valutato in RMI</em>
</p>

La versione interattiva richiede autenticazione Databricks; il repository contiene il
[PDF completo](dashboard/databricks/pdf/Affidabilita_Trasporto_Pubblico_Roma.pdf) e
l'[export JSON](dashboard/databricks/dashboard/Affidabilita_Trasporto_Pubblico_Roma.lvdash.json).
Gli export del 26 ottobre 2026 mostrano dati operativi fino al feed delle 08:57 e pagine
predittive Spark storiche del 2 ottobre.

### Power BI

Report Power BI bilingue IT/EN di Rome Public Transport Reliability, consultabile online senza
autenticazione, con cinque pagine: Panoramica esecutiva, Affidabilità della rete, Propagazione
dei ritardi, Monitoraggio predittivo, Prestazioni del modello. Modello semantico Import su Gold
con schema a stella e 303 misure DAX; riconciliazione SQL/DAX documentata (292 controlli: 290 PASS,
2 INFO, 0 FAIL); bilinguismo con field parameters, un solo
visual per grafico. Snapshot validato `e41aed67`: watermark operativo 4 dicembre 2026, 10:29; aggiornamento
Gold 10:51; replay predittivo Spark storico del 2 ottobre. Non è un dato in tempo reale: lo
snapshot si aggiorna manualmente.

[Dashboard interattiva](https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9) ·
[pagine, modello e riconciliazione](dashboard/powerbi/README.md). La Panoramica esecutiva è
mostrata in [apertura](#esplora-il-progetto).

## Documentazione

| Documento | Contenuto |
| --- | --- |
| [PACE](docs/PACE.md) | Metodologia, decisioni, risultati completi e scostamenti |
| [Decisioni architetturali](docs/ARCHITECTURE_DECISIONS.md) | ADR, incluso il passaggio al runtime scikit-learn |
| [Audit ingestion](docs/INGESTION_AUDIT.md) | Colonne audit, rollout e frequenza dell'ingestion |
| [Rollout downstream](docs/DOWNSTREAM_RUNTIME_ROLLOUT.md) | Job, run validati, benchmark, dispatch Persist |
| [Input di scoring](docs/CURRENT_SCORING.md) | Contratto delle 47 feature, audit leakage, pruning E1/O1 |
| [Service date](docs/SERVICE_DATE_QUALITY.md) · [Silver 06](docs/SILVER_06_RECOVERY.md) | Data Quality, quarantena e recovery |
| [Model serving](docs/MODEL_SERVING.md) · [Handoff ML](docs/OPERATIONAL_ML_HANDOFF.md) | Storia del serving Spark e contratto verso RMI |
| [Sicurezza](docs/SECURITY_HARDENING.md) · [Roadmap](docs/ROADMAP.md) | Hardening del repository e piano storico |
| [Dashboard](dashboard/databricks/README.md) · [Power BI](dashboard/powerbi/README.md) | Provenienza degli export e livello Power BI |

Il codice è organizzato in `notebooks/` (pipeline Databricks), `contracts/` (contratto ML
operativo), `jobs/` (template del Job), `tests/` e `scripts/` (verifiche locali eseguite in CI).

## Limiti

Le osservazioni future GTFS-Realtime sono proxy operativi e possono essere previsioni riviste;
posizioni mancanti, variazioni degli orari e il cambio del giorno di servizio ne limitano
l'interpretazione. Otto date di servizio non dimostrano generalizzazione sul lungo periodo; il
replay non è una nuova valutazione TEST. Gli export della dashboard sono statici e datati.
Databricks Free Edition ha quote e nessuno SLA: l'affidabilità di lungo periodo non è dimostrata.

## License and Data Attribution

Original source code is Open Source under the [Apache License 2.0](LICENSE).
Copyright 2026 Matteo Cavo.

Third-party components and public transport data remain under their applicable
upstream licenses. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for Roma
data attribution, licensing exceptions and the scope of the original work.
