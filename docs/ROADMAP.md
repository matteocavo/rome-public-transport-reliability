# Roadmap operativa

Decisione: [ADR-001](ARCHITECTURE_DECISIONS.md). Contratti e criteri di accettazione:
[handoff operativo](OPERATIONAL_ML_HANDOFF.md). Ogni rollout runtime richiede
un'autorizzazione separata; il rollout dati del 26 ottobre è stato autorizzato e validato, con il nuovo trigger downstream ancora in pausa.

| Ordine | Risultato previsto | Criteri di accettazione / responsabilità |
| --- | --- | --- |
| A | Handoff ML operativo (questa PR) | Contratti degli input grezzi congelati, strategia di export basata su misure, separazione storico/operativo, audit dashboard; nessun backend |
| B | Freshness e orchestrazione downstream Databricks | Job separato 06 → 07 → input scoring 08 → Gold operativo ACTIVE ogni 3 ore in modalità ibrida (incremental/full automatico, fail-closed); implementazione e validazione iniziale completate (28 novembre 2026), monitoraggio ordinario. Ingestion 05 invariata. Quota Free residua non verificabile; deletion vector e OPTIMIZE esterni da osservare, nessuno SLA |
| C | Creazione di `rome-mobility-intelligence` | Futuro repository separato; FastAPI/sklearn, definizioni n8n, React/UI; non creato da questa PR |
| D | Training/valutazione/persistenza Python | Dataset curato dimensionato sulla capacità, purging temporale, nuova selezione/calibrazione/validazione della soglia, artifact completo immutabile e ricaricamento nativo/parità |
| E | Inference FastAPI | Percorso indipendente basato solo sugli input, modello/contratto validati, controlli di freshness, test su categorie sconosciute/NULL e nessun fit durante inference |
| F | Storico delle prediction | Append/rilascio idempotenti, lineage di modello/soglia/sorgente, riconciliazione, maturazione della valutazione; nessuna sovrascrittura silenziosa del replay di riferimento |
| G | Orchestrazione n8n | Polling della readiness, chiamate backend idempotenti, retry/backoff/alert; nessuna duplicazione della pianificazione ingestion o delle trasformazioni Spark |
| H | Completamento serving/API | Risorse Gold/readiness/modello/prediction coerenti per versione, stati espliciti di dati non aggiornati/non disponibili, paginazione/autenticazione |
| I | React + Google AI Studio | Frontend istituzionale chiaro e accessibile che consuma API; generazione/iterazione UX/UI con Google AI Studio, nessun dato live inventato |
| J | Livello di insight AI | Sintesi collegate alle evidenze, con date delle sorgenti e freshness, dopo l'accettazione delle API e della qualità dei dati |
| K | Power BI | Presentazione portfolio separata su Gold curato; non l'app operativa |

L'allineamento di testi/configurazione dashboard è preparato nel repository in A.
Deployment del draft live, publish, export PDF e sostituzione degli screenshot interessati
richiedono un rollout separato autorizzato, descritto [qui](../dashboard/databricks/README.md).
Fino ad allora i file binari sono evidenze storiche con problemi noti dichiarati,
non documentazione dell'architettura corrente.

Non si introduce una nuova PR5 numerata per il runtime operativo Spark: la persistenza
delle prediction appartiene a F, dopo la valutazione del modello esterno. Storia PR1-PR4,
test e notebook esistenti restano evidenze di ricerca/riferimento. Nessun componente
del target richiede compute ML classic a pagamento.

**Stato runtime dopo attivazione del 26 ottobre 2026:** Job downstream `1084265487272426` **ACTIVE**, trigger periodico ogni **2 ore**, 06 → 07 → input scoring 08 → Gold operativo 13. Una run automatica e una run manuale equivalente verificate. Ultimo batch validato: feed **1793015012 / 2026-10-26T12:43:32+01:00**, Silver osservazioni v13, enrichment v13 (57,493,151 righe), scoring v9 (23,039 righe). Gold refresh **2026-10-26T12:43:28.368Z**, qualità PASSED e dashboard_ready YES. La quota Free residua non è verificabile; sostenibilità di lungo periodo e SLA non dimostrati. Ingestion 05 ogni 10 minuti invariata; prediction e metriche ML restano storiche. [Evidenze e limiti](DOWNSTREAM_RUNTIME_ROLLOUT.md). **Aggiornamento 28 novembre 2026:** Job ora in modalità ibrida (3 ore, incremental/full automatico), validazione iniziale conclusa con GO, monitoraggio ordinario ([dettagli](DOWNSTREAM_RUNTIME_ROLLOUT.md#modalità-ibrida-incrementalfull-2728-novembre-2026)).

## Direzione futura: NeTEx e mobilità multimodale

Estensione possibile da Roma al Lazio e a più operatori e modalità, sui dati NeTEx del
National Access Point CCISS/MIT. Target Release `Future`: nessuna implementazione avviata,
nessun impatto sulle milestone correnti né sulla release RMI v1.0.2. Principi, vincoli
(indipendenza, licenze per analisi interna e per pubblicazione, priorità alla
stabilizzazione) e sequenza: [direzione strategica](MULTIMODAL_NETEX_DIRECTION.md).
Epic in Backlog, priorità P3, Target Release `Future`: [#49](https://github.com/matteocavo/rome-public-transport-reliability/issues/49) (RPT, discovery dati) e
[rome-mobility-intelligence#108](https://github.com/matteocavo/rome-mobility-intelligence/issues/108)
(RMI, scope del serving, bloccata da [#49](https://github.com/matteocavo/rome-public-transport-reliability/issues/49)). Decisione: [ADR-002](ARCHITECTURE_DECISIONS.md#adr-002-netex-e-mobilità-multimodale-come-evoluzione-futura).
