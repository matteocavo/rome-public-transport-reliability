# Architettura

Questo documento conserva il diagramma dettagliato dell'architettura RPT. Il README mostra una
sintesi compatta; qui sono rappresentati i singoli notebook, il Job downstream e i due flussi
distinti verso Rome Mobility Intelligence.

## Diagramma dettagliato

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 24, "rankSpacing": 36, "padding": 6, "wrappingWidth": 150}}}%%
flowchart TB
    RT["GTFS-Realtime"]
    STA["GTFS Static"]
    BRZ[("05 ingestion<br/>Bronze + audit")]
    STB[("01–03 Static<br/>Bronze/Silver")]
    RT --> BRZ
    STA --> STB

    PRE{"Job downstream<br/>06a preflight"}
    SLV[("06 Silver<br/>quality gate")]
    ENR["07 enrichment"]
    FEAT[("08 feature<br/>input scoring")]
    GOLD[("13 Gold")]
    DISP["14 dispatch"]
    PRE --> SLV --> ENR --> FEAT --> GOLD --> DISP

    subgraph ML["ML storico · MLflow"]
        LAB["09 etichette"]
        TRN["10–11 training"]
        RPL["12 replay"]
        LAB --> TRN --> RPL
    end

    BI["Dashboard Databricks<br/>Power BI<br/>in sviluppo"]

    subgraph RMI["RMI"]
        GHA["Workflow<br/>Persist"]
        BE["FastAPI<br/>scikit-learn"]
        GHA -- "persist<br/>autenticato" --> BE
    end

    BRZ --> PRE
    STB --> ENR
    FEAT --> LAB
    RPL -. storico .-> GOLD
    GOLD --> BI
    DISP -- "workflow_dispatch<br/>solo avvio" --> GHA
    FEAT -- "input scoring<br/>SQL read-only" --> BE
```

GTFS Static segue un percorso separato (notebook 01–03); il notebook 05 acquisisce soltanto i
feed GTFS-Realtime. I notebook 06a–14 compongono il Job downstream
([template](../jobs/downstream_hybrid_refresh.json)). La linea tratteggiata indica il
riferimento storico del ML Spark. Le decisioni architetturali sono in
[ARCHITECTURE_DECISIONS.md](ARCHITECTURE_DECISIONS.md).

## Detailed diagram (English)

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 24, "rankSpacing": 36, "padding": 6, "wrappingWidth": 150}}}%%
flowchart TB
    RT["GTFS-Realtime"]
    STA["GTFS Static"]
    BRZ[("05 ingestion<br/>Bronze + audit")]
    STB[("01–03 Static<br/>Bronze/Silver")]
    RT --> BRZ
    STA --> STB

    PRE{"Downstream Job<br/>06a preflight"}
    SLV[("06 Silver<br/>quality gate")]
    ENR["07 enrichment"]
    FEAT[("08 features<br/>scoring input")]
    GOLD[("13 Gold")]
    DISP["14 dispatch"]
    PRE --> SLV --> ENR --> FEAT --> GOLD --> DISP

    subgraph ML["Historical ML · MLflow"]
        LAB["09 labels"]
        TRN["10–11 training"]
        RPL["12 replay"]
        LAB --> TRN --> RPL
    end

    BI["Databricks dashboard<br/>Power BI<br/>in development"]

    subgraph RMI["RMI"]
        GHA["Workflow<br/>Persist"]
        BE["FastAPI<br/>scikit-learn"]
        GHA -- "authenticated<br/>persist" --> BE
    end

    BRZ --> PRE
    STB --> ENR
    FEAT --> LAB
    RPL -. historical .-> GOLD
    GOLD --> BI
    DISP -- "workflow_dispatch<br/>trigger only" --> GHA
    FEAT -- "scoring input<br/>read-only SQL" --> BE
```

GTFS Static follows a separate path (notebooks 01–03); notebook 05 ingests only the
GTFS-Realtime feeds. Notebooks 06a–14 make up the downstream Job
([template](../jobs/downstream_hybrid_refresh.json)). The dashed line marks the historical
Spark ML reference.
