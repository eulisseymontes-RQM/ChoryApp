# Carnitas El Jarocho — End-to-End Databricks Medallion Lakehouse & Operational POS

## Motivation & Vision

I am an Actuarial Science student specializing in Data Science—focused on mathematical statistics, data analysis, and feature engineering. Rather than filling my GitHub portfolio with isolated toy datasets, I wanted to build a real-world data system from raw operational capture all the way to prescriptive business strategy.

The opportunity came from my uncle's taqueria in Mexico, **Carnitas El Jarocho**. Every day, orders are recorded at the counter and tables, dispatched through a **Cloudflare** serverless endpoint, and landed as raw JSON batches in **Databricks**. From there, the entire data lifecycle lives inside a **Databricks Medallion Architecture** (`Bronze -> Silver -> Gold`):

- **File-Arrival Triggered Databricks Jobs**: Newly landed JSON documents automatically trigger ingestion pipelines on Databricks compute clusters without manual intervention.
- **Deliberately Nested Semi-Structured Payloads**: I designed the upstream JSON schema to include multi-level nested arrays (terminal metadata, cancellation audit lists, order headers, and itemized product lines including weighable kilograms) specifically to practice realistic schema enforcement, array explosion, deduplication, and relational modeling in **PySpark** and **Spark SQL**.
- **Delta Lake & Unity Catalog**: Full ACID persistence across Bronze, Silver, and 9 analytical Gold Delta tables backed by Unity Catalog Managed Volumes.
- **Closed-Loop Serving**: Gold tables are consolidated into a compact JSON serving layer, returned via Cloudflare to the web app's Analytics dashboard so business decisions go directly back to the taqueria floor.

### Data Science in the Era of AI Agents

My core technical stack is **Python, R, and SQL** for statistical modeling, analytics, and data engineering—not frontend web development. Building this project proved to me why the new era of AI-assisted engineering is so transformative: by pairing scientific domain knowledge and data architecture with AI agents to handle auxiliary operational interfaces, a single data scientist can deliver production-grade data products end-to-end. Never before has it been so efficient to turn rigorous data insights into usable tools for small businesses—allowing us to spend less time fighting boilerplate and more time **asking better questions in a world that already has plenty of answers**.

---

## Repository Structure (`develop` branch)

```text
ChoryApp/
├── Pipeline_Medallion_El_Jarocho.ipynb   # Core Databricks Medallion pipeline (PySpark, Spark SQL, Auto Loader, Delta Lake)
├── index.html                            # Single-file offline-first POS & Gold analytics viewer (GitHub Pages)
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
    A["POS Web App (Offline IndexedDB)"] -->|"Daily Closeout JSON Batch (POST)"| B["Cloudflare Worker"]
    B -->|"Land *.json"| C["Unity Catalog Volume: raw_cierres"]
    C -->|"File Arrival Trigger"| D["Databricks Job + Compute Cluster"]
    D -->|"Auto Loader (cloudFiles)"| E["Bronze: bronze_cierres_raw"]
    E -->|"PySpark / Spark SQL"| F["Silver: Cancellations, Headers, Details"]
    F -->|"Feature Engineering & Aggregation"| G["Gold: 9 Analytical & Strategy Delta Tables"]
    G -->|"Export JSON"| H["Unity Catalog Volume: gold/tablero_app.json"]
    H -->|"HTTPS GET"| B
    B -->|"Gold Metrics & Strategies"| A
```

---

## Detailed Breakdown of Repository Components

### 1. Databricks Medallion Pipeline (`Pipeline_Medallion_El_Jarocho.ipynb`)

This notebook is the core engineering and analytical engine of the repository, running in Unity Catalog (`jarocho.jarochotacos`) with managed volumes (`raw_cierres`, `metadata`, `gold`):

- **Block 0 — Infrastructure & Controlled Hard Reset**:
  Provisions the Unity Catalog schema, managed volumes, and checkpoint paths, with an optional commented reset routine for full historical replays from raw JSON files.
- **Block 1 — Bronze Layer (`bronze_cierres_raw`)**:
  Uses **Databricks Auto Loader (`cloudFiles`)** with an explicit `StructType` (`esquema_lote_json`) and `trigger(availableNow=True)` to incrementally ingest multi-line JSON files upon arrival, recording source file lineage (`_metadata.file_path`) and ingestion timestamps.
- **Block 2 — Silver Layer (`silver_ordenes_canceladas`, `silver_ordenes_cabecera`, `silver_ordenes_detalle`)**:
  - Explodes post-sync cancellation audit arrays (`LATERAL VIEW EXPLODE`) and removes voided orders via `LEFT ANTI JOIN`.
  - Deduplicates retried batches using `ROW_NUMBER() OVER (PARTITION BY orden_id ORDER BY enviado_en DESC)`.
  - Engineers business and actuarial features: ISO/weekday calendar indices, Mexican *Quincena* payday-cycle segments (`Quincena`, `Fin de Quincena`, `Día Regular`), sales channel (`Salón` vs. `Para Llevar`), party-size segments, and normalized SKU groupings (`Carnitas x Kg`).
- **Block 3 — Gold Layer (9 Analytical & Strategy Delta Tables)**:
  1. `gold_promedio_diario_dia_semana`: Average daily sales, diners, and orders by weekday (Monday–Sunday).
  2. `gold_distribucion_horaria_comensales`: Hourly diner traffic and average revenue per weekday plus an aggregate `TODOS` profile.
  3. `gold_promedio_ventas_periodo`: Weekly (`SEMANAL`) and monthly (`MENSUAL`) sales trends and average table ticket.
  4. `gold_productos_mas_vendidos`: SKU ranking by units sold, kilograms sold, total revenue, and revenue share.
  5. `gold_resumen_consulta_tiempo`: Multi-granularity KPI lookup across Day, Week, Month, and Year.
  6. `gold_estrategia_combo_dia_flojo`: Slow-day combo recommender that identifies the lowest-revenue weekday, measures its revenue gap against the overall daily mean, analyzes its channel/party/product profile, evaluates four margin-smart combos (avoiding margin-eroding 2x1 taco discounts), flags the best-fit primary recommendation, and computes exact break-even combo targets.
  7. `gold_estrategia_horas_valle`: Detects off-peak hours (<65% of global hourly mean) for targeted promotions vs. peak hours (>135%) where discounting should be avoided.
  8. `gold_estrategia_combos_mesa`: Measures beverage attachment rate per diner across party sizes and triggers drink-bundle suggestions below 50%.
  9. `gold_estrategia_efecto_quincena`: Quantifies revenue and ticket shifts across Mexican payday (*Quincena*) windows.
- **Block 4 — Gold Serving Export**:
  Serializes Gold tables via Pandas into `/Volumes/jarocho/jarochotacos/gold/tablero_app.json` for lightweight consumption by Cloudflare and the analytics dashboard.

### 2. Operational POS & Auxiliary PWA Files (`index.html`, `sw.js`, `pwa/`)

`index.html`, `sw.js`, `pwa/manifest.json`, and `pwa/icon.png` were generated with AI agents as lightweight operational tooling rather than a custom frontend engineering showcase. Their sole purpose is to give the taqueria staff a reliable, offline-capable mobile POS (built with Tailwind CSS, Dexie.js/IndexedDB, and Chart.js, hosted on GitHub Pages) that produces structured JSON closeout batches for Databricks and renders the resulting Gold analytics and strategy recommendations back on the device. Because the app operates in a Mexican taqueria, visible UI labels and strategy messages remain in Spanish while all code comments and repository documentation are maintained in English.
