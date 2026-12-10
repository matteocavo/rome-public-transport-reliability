# Rome Public Transport Reliability: dashboard Power BI

**🇮🇹 Italiano** | [🇬🇧 English](README_EN.md)

## Presentazione e obiettivi

Report Power BI bilingue IT/EN che presenta il livello Gold di Rome Public Transport Reliability
(RPT): affidabilità della rete, propagazione dei ritardi, replay predittivo storico e metriche del
modello. È una presentazione analitica separata dall'app operativa
[Rome Mobility Intelligence](https://github.com/matteocavo/rome-mobility-intelligence) e affianca
la [dashboard Databricks](../databricks/README.md), con le stesse cinque pagine e metriche
riconciliate con query SQL sul livello Gold.

Obiettivi: rendere leggibili i risultati del Lakehouse senza accesso a Databricks, mostrare in modo
esplicito provenienza e freschezza dei dati e tenere separate le metriche osservate, il replay
predittivo storico e il modello operativo.

## Dashboard interattiva

### [Apri la dashboard Power BI](https://app.powerbi.com/view?r=eyJrIjoiODEwZDc0ZjItNDExNi00MGVkLWI5NjEtZTI3YjYzMThkMDhhIiwidCI6IjgwNjZmMmRlLTgxZDctNGVjNC04Y2E5LTgzNzVjOTA4NjViNSJ9)

Accesso pubblico, senza autenticazione. La dashboard è interattiva ma **non è in tempo reale**:
usa uno snapshot Import validato del livello Gold, aggiornato manualmente.

## Snapshot validato

| Elemento | Valore |
| --- | --- |
| Release Gold | `e41aed67-a79c-4312-83cf-e1f236e327e0` (quality gate `PASSED`, `dashboard_ready = YES`) |
| Watermark operativo | 4 dicembre 2026, 10:29 (Europe/Rome) |
| Aggiornamento Gold | 4 dicembre 2026, 10:51 (Europe/Rome) |
| Replay predittivo Spark | 2 ottobre 2026, 10:03 (Europe/Rome), storico e non live |

| Metrica | Valore |
| --- | --- |
| Osservazioni della rete | **105.825.005** |
| Linee monitorate / in classifica (≥ 1.000 osservazioni) | **433** / 412 |
| Corse analizzate | **194.637** |
| Snapshot del feed / giorni di servizio | 5.868 / 64 |
| Tasso di ritardi ≥ 5 min | **17,9%** |
| Ritardo tipico (mediana) / P95 | -50 s / 1.226 s |
| Osservazioni scorate nel replay Spark | 17.177 (tasso previsto di ritardi ≥ 5 min 16,5%) |
| Classificatore Spark storico, TEST | F1 82,8% · ROC-AUC 96,9% · PR-AUC 90,6% (soglia p > 0,45) |
| Regressione Persistence storica, TEST | MAE 137 s |

## Le cinque pagine

### Panoramica esecutiva
KPI operativi della rete, distribuzione dei ritardi alla fermata osservata, percentili, copertura
e freschezza dei dati. I riquadri predittivi sono dichiarati come replay Spark storico.

![Panoramica esecutiva](screenshots/p1_executive_overview_it.png)

### Affidabilità della rete
Classifiche di linee e fermate per tasso di ritardi ≥ 5 min e per P95, con soglie minime di
osservazioni; andamento per fascia oraria, per ora e tra feriali e fine settimana.

![Affidabilità della rete](screenshots/p2_network_reliability_it.png)

### Propagazione dei ritardi
Matrice delle transizioni tra fermata precedente e corrente sulle coppie con ritardo noto,
principali recuperi e aggravamenti. Descrive stime contemporanee del feed, non esiti futuri.

![Propagazione dei ritardi](screenshots/p3_delay_propagation_it.png)

### Monitoraggio predittivo
Replay Spark storico del 2 ottobre 2026: distribuzione del rischio, linee e fermate a rischio
più alto, casi a massima priorità (una riga per corsa) e relazione tra ritardo attuale e rischio
previsto su un campione deterministico del 10%.

![Monitoraggio predittivo](screenshots/p4_predictive_monitoring_it.png)

### Prestazioni del modello
Metriche storiche di validation e TEST del classificatore Random Forest e della regressione
Persistence. Il modello operativo scikit-learn (soglia p ≥ 0,35) è servito e valutato in
Rome Mobility Intelligence e non è rappresentato da queste metriche.

![Prestazioni del modello](screenshots/p5_model_performance_it.png)

## Modello semantico e architettura dei dati

- 51 tabelle, 342 colonne, 303 misure DAX, 22 tabelle field parameter; cultura del modello it-IT.
- Modalità Import da tabelle Gold Databricks (Unity Catalog), lette con `VERSION AS OF` sulle
  versioni Delta della release validata e filtrate sul `refresh_id` della release.
- Schema a stella: tabelle dei fatti per KPI di rete, linee, fermate, andamento temporale,
  transizioni di ritardo, osservazioni del replay predittivo e metriche del modello, più una
  tabella di metadati della release.
- 11 relazioni molti-a-uno a direzione singola, nessuna relazione molti-a-molti o bidirezionale.
- Le tabelle storiche del modello (replay e metriche) sono fissate su versioni proprie e non
  cambiano con l'aggiornamento dei dati operativi.
- Riproducibilità: lo snapshot è identificato dalla release e dalle versioni Delta lette, quindi
  è ricostruibile in modo deterministico finché quelle versioni restano disponibili. La
  disponibilità delle versioni Delta storiche dipende dalla retention delle tabelle e non è
  garantita nel tempo; il report pubblicato, i PDF e gli screenshot conservano i valori dello
  snapshot indipendentemente dalla retention.

## Misure DAX e riconciliazione SQL/DAX

Le misure DAX rispettano granularità, denominatori e soglie del livello Gold: percentili e
mediane sono letti solo alla granularità in cui sono calcolati, le classifiche usano le soglie
minime di osservazioni e i pareggi sono gestiti in modo esplicito.

La riconciliazione è stata eseguita sullo snapshot validato confrontando query SQL indipendenti
con i risultati DAX del modello: **292 controlli: 290 PASS, 2 INFO, 0 FAIL**. I due controlli INFO
sono informativi: età del feed all'importazione, che dipende dal momento della lettura, ed
eleggibilità memorizzata. Le
modifiche successive hanno riguardato solo presentazione e localizzazione, senza cambiare la
semantica delle misure; i valori chiave sono stati riverificati dopo il restyling.

## Bilinguismo IT/EN

Un solo report, un solo modello semantico e un solo visual per ogni grafico, tabella e KPI.
Il cambio lingua usa i
[field parameters](https://learn.microsoft.com/power-bi/guidance/data-translation-implement-field):
uno slicer unico sincronizzato su tutte le pagine filtra i parametri di campo che scelgono le
colonne IT o EN di assi, legende e intestazioni; titoli, KPI e note sono guidati da misure di
testo. Non ci sono visual duplicati per lingua né segnalibri di localizzazione.

## Interattività e navigazione

- Menu con pulsanti nativi di navigazione tra le cinque pagine e selettore di lingua su ogni pagina.
- Filtri incrociati tra i visual, tooltip e ordinamenti delle tabelle.
- Nelle classifiche di linee e fermate di Affidabilità della rete i pari merito sono mostrati.
- Nella versione pubblica l'esportazione dei dati dai visual non è disponibile.

## Download

- [PDF in italiano](pdf/RomePublicTransportReliability_IT.pdf)
- [PDF in inglese](pdf/RomePublicTransportReliability_EN.pdf)

I PDF sono export statici dello snapshot indicato sopra.

## Aggiornamento dello snapshot

Lo snapshot si aggiorna manualmente e solo quando una nuova release Gold supera i controlli:

1. quality gate della release (`PASSED`, `dashboard_ready = YES`) e nessuna elaborazione in corso;
2. aggiornamento del `refresh_id` e delle versioni Delta delle sole tabelle operative;
3. tabelle storiche del modello invariate (replay del 2 ottobre 2026 e metriche TEST), previa
   verifica che le loro versioni Delta siano ancora leggibili;
4. ripetizione della riconciliazione SQL/DAX e dei controlli di freschezza;
5. nuovo export di PDF e screenshot e ripubblicazione del report.

Watermark operativo e data di aggiornamento Gold sono mostrati in ogni pagina.

## Metodologia, limitazioni e attribuzioni

### Metodologia

- Ritardi operativi: ritardo riportato dal feed GTFS-Realtime alla fermata osservata, in fasce
  In anticipo (< −60 s), Regolare [−60, 180) s, Ritardo moderato [180, 300) s,
  Ritardo ≥ 5 min (≥ 300 s); tassi e classifiche calcolati sui ritardi noti.
- Classifiche: almeno 1.000 osservazioni con ritardo noto per le linee, 500 per le fermate.
- Evento ML storico: `next_stop_delay_ge_300s`, proxy futuro GTFS-Realtime; flag Spark con p > 0,45.
- Fuso orario di riferimento: Europe/Rome.

### Limitazioni

- Dati non in tempo reale: snapshot statico, aggiornato manualmente.
- Le pagine predittive mostrano un replay Spark storico, non previsioni live; le metriche del
  modello sono storiche e non valutano il modello operativo scikit-learn.
- I ritardi sono quelli riportati dal feed GTFS-Realtime alla fermata osservata, non arrivi
  certificati.
- I separatori numerici di assi, etichette e celle delle tabelle seguono la lingua del client
  (browser o sistema), non lo slicer: nei PDF inglesi compaiono separatori italiani. KPI, titoli e
  testi sono localizzati.
- Publish to web rende accessibili a chiunque i dati del modello, non solo quelli visualizzati:
  il modello contiene dati derivati dalle fonti indicate sotto e risultati del progetto.

### Fonti e attribuzione

Fonte dei dati: Roma Servizi per la Mobilità,
[Dati del Trasporto Pubblico (GTFS) del Comune di Roma](https://www.dati.gov.it/view-dataset/dataset?id=dati-del-trasporto-pubblico-gtfs-del-comune-di-roma)
(GTFS statico e GTFS-Realtime).

- La scheda del Catalogo nazionale dei dati aperti dichiara la licenza
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/deed.it) per tre distribuzioni: GTFS
  statico, Trip Updates e Vehicle Positions.
- Il feed GTFS-Realtime **Service Alerts** non è tra le distribuzioni catalogate: le sue condizioni
  di riutilizzo sono in verifica. Nel report ne deriva solo l'indicatore di allerta attiva del
  replay predittivo, senza testi degli avvisi. Il classificatore Spark storico usa inoltre tra le
  feature indicatori derivati da Service Alerts (presenza e numero di allerte attive, deviazioni,
  lavori): le pagine ne mostrano solo risultati aggregati e il flag di allerta attiva, senza testi
  o dettagli degli avvisi.
- I feed realtime sono acquisiti dagli indirizzi pubblicati su romamobilita.it, diversi da quelli
  delle distribuzioni catalogate: la corrispondenza tra le due pubblicazioni non è stata verificata.

Aggregati, metriche e previsioni sono elaborazioni del progetto e non dati ufficiali.

Progetto indipendente, non affiliato né approvato da Roma Capitale, Roma Servizi per la
Mobilità o ATAC. I sorgenti del report Power BI non sono pubblicati; layout, testi e misure sono
lavoro originale dell'autore. Vedi [THIRD_PARTY_NOTICES](../../THIRD_PARTY_NOTICES.md).
