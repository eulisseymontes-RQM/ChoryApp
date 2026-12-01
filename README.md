# Carnitas El Jarocho — End-to-End Databricks Medallion Lakehouse & Operational POS

## Motivation & Vision

I am an Actuarial Science student specializing in Data Science—focused on mathematical statistics, data analysis, and feature engineering. Rather than filling my GitHub portfolio with isolated toy datasets, I wanted to build a real-world data system from raw operational capture all the way to analytical business intelligence and financial control.

The opportunity came from my uncle's taqueria in Mexico, **Carnitas El Jarocho**. Every day, table and takeout orders plus operational accounting events are recorded in an offline-first web app, dispatched through a **Cloudflare** serverless endpoint, and landed as raw JSON batches in **Databricks**. From there, the entire data lifecycle lives inside a **Databricks Medallion Architecture** (`Bronze -> Silver -> Gold`):

- **File-Arrival Triggered Databricks Jobs**: Newly landed JSON documents in isolated Unity Catalog Volumes automatically trigger ingestion pipelines on Databricks compute clusters without manual intervention.
- **Deliberately Nested Semi-Structured Payloads**: I designed the upstream JSON schemas to include multi-level nested arrays (terminal metadata, cancellation and deletion audit lists, order headers, itemized product lines with weighable kilograms, customizable meat cuts, soft-drink flavors, and accounting cash-flow snapshots) specifically to practice realistic schema enforcement, array explosion, deduplication, and relational modeling in **PySpark** and **Spark SQL**.
- **Delta Lake & Unity Catalog**: Full ACID persistence across dual Bronze tables, normalized Silver order/meat/accounting tables, and 9 analytical and accounting Gold Delta tables backed by Unity Catalog Managed Volumes.
- **Closed-Loop Serving**: Gold tables and accounting snapshots are consolidated into a compact JSON serving layer, returned via Cloudflare to the app's Analytics and Admin Accounting dashboards so insights flow directly back to the taqueria floor.

### Data Science in the Era of AI Agents

My core technical stack is **Python, R, and SQL** for statistical modeling, analytics, and data engineering—not frontend web development. Building this project proved to me why the new era of AI-assisted engineering is so transformative: by pairing scientific domain knowledge and data architecture with AI agents to handle auxiliary operational interfaces, a single data scientist can deliver production-grade data products end-to-end. Never before has it been so efficient to turn rigorous data insights into usable tools for small businesses—allowing us to spend less time fighting boilerplate and more time **asking better questions in a world that already has plenty of answers**.

---

## Repository Structure (`develop` branch)

```text
DataBricks-solutions-taqueria/
├── Pipeline_Medallion_El_Jarocho.ipynb   # Core Databricks Medallion pipeline (PySpark, Spark SQL, Auto Loader, Delta Lake)
├── index.html                            # Single-file offline-first POS, Analytics & Admin Accounting app (GitHub Pages)
├── sw.js                                 # Root-scoped Service Worker for offline caching on GitHub Pages
├── pwa/
│   ├── manifest.json                     # Web App Manifest for installable mobile PWA behavior
│   └── icon.png                          # Application launcher icon
└── README.md                             # Project motivation, architecture, and technical documentation
```

---

## System Data Flow

```mermaid
flowchart LR
    A["POS Web App (Ephemeral Day Cache + Outbox)"] -->|"Closeout JSON (POST)"| B["Cloudflare Worker"]
    A -->|"Accounting JSON (POST save_accounting)"| B
    B -->|"Land *.json"| C1["Unity Catalog Volume: raw_cierres"]
    B -->|"Land *.json"| C2["Unity Catalog Volume: raw_contaduria"]
    C1 -->|"Auto Loader (cloudFiles)"| D1["Bronze: bronze_cierres_raw"]
    C2 -->|"Auto Loader (cloudFiles)"| D2["Bronze: bronze_contaduria_raw"]
    D1 -->|"PySpark / Spark SQL"| E["Silver: Orders & Accounting Tables"]
    D2 -->|"PySpark / Spark SQL"| E
    E -->|"Feature Engineering & Aggregation"| F["Gold: 9 Analytical & Accounting Delta Tables"]
    F -->|"Export JSON"| G["Unity Catalog Volume: gold/tablero_app.json"]
    G -->|"HTTPS GET"| B
    B -->|"Metrics, Product Kg & Accounting State"| A
```

---

## Detailed Breakdown of Repository Components

### 1. Databricks Medallion Pipeline (`Pipeline_Medallion_El_Jarocho.ipynb`)

This notebook is the core engineering and analytical engine of the repository, running in Unity Catalog (`jarocho.jarochotacos`) across four managed volumes (`raw_cierres`, `raw_contaduria`, `metadata`, `gold`):

- **Block 0 — Infrastructure & Controlled Full-History Replay**:
  Provisions the Unity Catalog schema, managed volumes, and checkpoint paths, with an `EJECUTAR_RESET_COMPLETO = False` switch that resets only Delta tables and Auto Loader checkpoints (never touching Unity Catalog Volumes) to replay all archived JSON files cleanly.
- **Block 1 — Dual Bronze Layer (`bronze_cierres_raw`, `bronze_contaduria_raw`)**:
  Uses **Databricks Auto Loader (`cloudFiles`)** with explicit `StructType` schemas, backward-compatible `mergeSchema` evolution for meat/drink attributes, and `trigger(availableNow=True)` across isolated volumes and checkpoints while recording full file lineage.
- **Block 2 — Silver Layer (`silver_ordenes_*`, `silver_ordenes_carnes_detalle`, `silver_gastos_*`, `silver_inversion_insumos`)**:
  - Explodes post-sync order cancellations and daily expense deletions (`LATERAL VIEW EXPLODE`) and removes voided records via `LEFT ANTI JOIN`.
  - Deduplicates retried batches using `ROW_NUMBER()` ordered by `enviado_en DESC`.
  - Normalizes base SKUs so customized items (such as multi-meat tacos, tortas, gorditas, or weighable carnitas) roll up accurately to one base unit while extracting clean meat-cut arrays (`silver_ordenes_carnes_detalle` with proportional supply equivalents) and soft-drink flavors.
  - Engineers business and actuarial features: ISO/weekday calendar indices, Mexican *Quincena* payday-cycle segments (`Quincena`, `Fin de Quincena`, `Día Regular`), sales channel (`Salón` vs. `Para Llevar`), party-size segments, and latest fixed salary/rent and weekly supply investment snapshots.
- **Block 3 — Gold Layer (9 Analytical & Accounting Delta Tables)**:
  1. `gold_promedio_diario_dia_semana`: Average daily sales, diners, and orders by weekday (Monday–Sunday).
  2. `gold_distribucion_horaria_comensales`: Hourly diner traffic and average revenue per weekday plus an aggregate `TODOS` profile.
  3. `gold_promedio_ventas_periodo`: Weekly (`SEMANAL`) and monthly (`MENSUAL`) sales trends and average table ticket.
  4. `gold_productos_mas_vendidos`: All-time SKU ranking by units sold, kilograms sold, total revenue, and revenue share.
  5. `gold_productos_por_periodo`: Period-scoped (`DIA`, `SEMANA`, `MES`, `ANIO`) product demand preserving both unit volume and real kilograms sold (`kilos_vendidos`).
  6. `gold_resumen_consulta_tiempo`: Multi-granularity KPI lookup across Day, Week, Month, and Year including operational day counts and worked-Thursday indicators (`trabajo_jueves`).
  7. `gold_contaduria_resumen_periodo`: Period-level accounting summary combining daily variable expenses, weekly supply investments, and worked-Thursday context.
  8. `gold_demanda_carnes_historico`: Historical demand across the 7 meat cuts (`Maciza` through `Lengua`) tracking order frequency, equivalent supply units, format breakdown, and unspecified baseline counts for future ingredient purchasing lists.
  9. `gold_demanda_refrescos_historico`: Historical demand across soft-drink flavors (`Coca`, `Jarrito`, `Boing`) tracking unit share and unspecified baseline counts.
  - *Future Roadmap*: Once the POS app accumulates broader historical usage and richer operational metadata, dedicated Business Strategy and automated supply-list Gold tables will be introduced here to model purchasing, pricing, and inventory recommendations.
- **Block 4 — Gold Serving Export**:
  Serializes Gold analytics and server-backed accounting snapshots into `/Volumes/jarocho/jarochotacos/gold/tablero_app.json` for lightweight consumption by Cloudflare, the Analytics tab, and the Admin Accounting view.

### 2. Operational POS & Auxiliary PWA Files (`index.html`, `sw.js`, `pwa/`)

`index.html`, `sw.js`, `pwa/manifest.json`, and `pwa/icon.png` were generated with AI agents as lightweight operational tooling rather than a custom frontend engineering showcase. They provide an offline-capable mobile POS (Tailwind CSS, Dexie.js/IndexedDB, and Chart.js on GitHub Pages) with a 3-step silent backup sync, diner-count verification guard, and a password-protected Admin Accounting module (supporting daily variable expenses, Thursday-aware salary/rent savings provisions, and weekly supply investment amortization) backed by Databricks instead of permanent local storage. Because the app operates in a Mexican taqueria, visible UI labels remain in Spanish while all code comments and repository documentation are written for technical clarity.
