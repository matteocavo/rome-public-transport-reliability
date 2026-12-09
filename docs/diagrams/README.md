# Diagrammi di architettura

I diagrammi compatti dei README sono SVG statici generati da questa directory:

- `generate_architecture_svg.py`: generatore deterministico, solo libreria standard Python;
- `*-architecture.json`: specifica di nodi, archi, etichette e legenda in italiano e inglese.

Per rigenerarli dalla radice del repository:

```bash
python docs/diagrams/generate_architecture_svg.py
```

Il comando scrive quattro varianti per diagramma in `docs/images/architecture/`
(IT/EN, tema chiaro/scuro). I README le includono con `<picture>` e larghezza fissa di 640 px.
Gli SVG non contengono script, font o riferimenti esterni. Il diagramma dettagliato resta in
[ARCHITECTURE.md](../ARCHITECTURE.md).
