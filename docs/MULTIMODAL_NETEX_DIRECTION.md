# Direzione strategica: NeTEx e mobilità multimodale

Stato: **direzione approvata, nessuna implementazione avviata**. Target Release: `Future`.
Questa direzione non modifica le milestone M1–M8 né il perimetro della release RMI v1.0.2.

Epic di riferimento:
- RPT: `MM-RPT · NeTEx regional & multimodal data foundation · discovery (epic)`;
- RMI: `MM-RMI · Regional & multimodal network serving · scope definition (epic)`.

## 1. Contesto

Il National Access Point (NAP) del trasporto multimodale, catalogo CCISS/MIT, pubblica
dati del trasporto pubblico **programmato** in formato NeTEx, lo standard europeo con
profilo italiano. Il catalogo dichiara dati per più regioni e operatori, compreso il Lazio.

Per RPT e RMI questo apre una possibile evoluzione: da Roma al Lazio, da un solo feed GTFS
a più operatori e modalità di trasporto. La direzione è registrata qui per orientare le
decisioni future, non per avviare lavoro.

## 2. Fatti di riferimento

Le informazioni seguenti provengono da una verifica pubblica in sola lettura del catalogo,
riportata in [dataciviclab/dataset-incubator#993](https://github.com/dataciviclab/dataset-incubator/issues/993)
(17/12/2026). Sono dichiarazioni del catalogo o misure puntuali, non garanzie sulla fonte.

| Tema | Dato | Implicazione per RPT/RMI |
|---|---|---|
| Copertura dichiarata | 52 dataset NeTEx, 542 asset; editori dichiarati: 3 operatori e 18 regioni/province | La copertura effettiva va misurata |
| Licenza | Campo licenza «No licence – No contract» su tutti gli asset | Licenza da considerare non dichiarata |
| Freschezza | Ultima modifica nel catalogo oltre 30 giorni fa per 195 asset su 542, oltre un anno per 29; Cotral risulta modificato il 20/07/2025 a fronte di un aggiornamento dichiarato «mensile» | La freschezza va misurata per asset |
| Natura dei dati | Trasporto pubblico programmato | Nessun dato realtime nel perimetro NeTEx del NAP |
| Lazio, Livello 1 | 11 asset: 3 di trasporto pubblico (OP1, Cotral, `0083`) e 8 di mobilità condivisa | Perimetro naturale per una prima discovery |
| Identità operatore | Nomi e descrizioni degli asset non bastano a identificare l'operatore | Serve una mappatura esplicita |
| Accesso | Catalogo web senza API documentata; asset come snapshot di pochi giorni a URL variabile | Accesso fragile, serve versionamento esplicito |

Nota di Data Quality: la validazione XSD e l'assenza di riferimenti non risolti, verificate
su alcuni asset, sono condizioni necessarie ma non sufficienti. Non dimostrano da sole la
conformità completa al profilo né l'affidabilità, la completezza o la freschezza del dato.

## 3. Obiettivo

Rendere RPT e RMI capaci, in prospettiva, di analizzare e servire una rete **regionale e
multimodale**, partendo dal Lazio, con le garanzie attuali: provenienza, Data Quality
esplicita, freschezza dichiarata, licenze verificate, nessun dato obsoleto presentato come
attuale.

## 4. Principi e vincoli

1. **Indipendenza.** RPT e RMI restano indipendenti da DataCivicLab: nessuna dipendenza
   operativa da repository, pacchetti, servizi o dataset esterni al progetto. Le
   conoscenze pubbliche possono orientare la progettazione e test di confronto offline.
2. **Riservatezza.** Nei repository pubblici si riportano solo informazioni verificabili su
   fonti pubbliche o autorizzate esplicitamente.
3. **Licenze in due livelli.**
   - *Analisi interna*: uso dei dati per profilazione e valutazione tecnica, senza
     redistribuzione. Va chiarito e documentato prima della discovery.
   - *Pubblicazione*: redistribuzione di dati originali o derivati (aggregati, API,
     dashboard, snapshot). Richiede una licenza o un'autorizzazione esplicita.
4. **Stabilizzazione prima di tutto.** La validazione operativa in corso e la release RMI
   v1.0.2 hanno priorità. Nessuna integrazione in produzione prima della conclusione di
   v1.0.2 e del consolidamento di M3.
5. **Separazione dei ruoli.** RPT possiede ingestion, normalizzazione, Data Quality e Gold.
   RMI possiede serving, API e visualizzazione, senza query al SQL Warehouse provocate dal
   traffico pubblico.
6. **Costo zero o basso, previa approvazione.** Nessun aumento indiscriminato della
   frequenza dei job.
7. **Programmato, osservato e predetto restano distinti.** NeTEx descrive l'offerta
   pianificata: non va presentato come osservazione né usato per ML predittivo senza dati
   realtime e storici adeguati.

## 5. Evoluzione proposta

### RPT
- Ingestion NeTEx in streaming e normalizzazione multi-operatore.
- Data Quality: integrità referenziale, duplicati e versioni, calendari, freschezza per
  asset, mappatura degli operatori.
- Integrazione GTFS/NeTEx dove gli operatori coincidono, con riconciliazione esplicita.
- Analisi multimodali e regionali.
- Estensione dei modelli ML solo con dati realtime e storici adeguati.

### RMI
- Visualizzazione della rete regionale e multimodale, con freschezza e provenienza per
  operatore.
- API multi-operatore con contratti versionati.
- Analisi della copertura territoriale.
- Estensione delle capacità predittive solo dove supportata dai dati e validata.

## 6. Sequenza indicativa

| Fase | Contenuto | Condizione |
|---|---|---|
| 0 | Registrazione della direzione e delle epic `Future` | Completata solo dopo la creazione delle epic, la verifica della board e il merge delle PR documentali RPT e RMI |
| 1 | Discovery tecnica su Cotral: profilo, freschezza, copertura, mappatura operatore, realtime, costi | Criteri di ingresso di MM-RPT |
| 2 | Estensione agli altri asset TPL del Lazio | Esito positivo della fase 1 |
| 3 | Mobilità condivisa (anagrafica statica) e analisi multimodali | Copertura tecnica e licenza verificate |
| 4 | Serving regionale RMI | Contratto dati RPT approvato e licenza di pubblicazione |
| 5 | ML multi-operatore | Fonti realtime e storico adeguati, scope M5/M6 approvato |

Una milestone dedicata (per esempio «M9 · Regional & Multimodal Mobility») resta una
possibilità da valutare quando la fase 1 sarà conclusa. Non è una milestone approvata.

## 7. Rischi

- Licenza non dichiarata: blocca qualsiasi pubblicazione.
- Asset datati o con validità breve e URL variabile.
- Accesso al catalogo senza API documentata.
- Volumi elevati per alcuni asset rispetto ai limiti di memoria e di costo dell'architettura
  zero-cost (Databricks Free Edition, backend RMI).
- Mappatura operatori incompleta o ambigua.
- Duplicazione di lavoro già svolto altrove se lo scope della discovery non è delimitato.
