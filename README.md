# 🥑 FreshCast

> A grocery demand-forecasting pipeline that **refuses to forecast on bad data.**
> It ingests transaction, inventory, and operational feeds for a multi-store chain, forecasts unit demand per product per store multiple times a day, and holds back any forecast whose upstream data can't be trusted — because a wrong forecast means either spoiled inventory or an empty shelf.

![Python](https://img.shields.io/badge/Python-3.11%2B-blue)
![Dagster](https://img.shields.io/badge/Orchestration-Dagster-purple)
![BigQuery](https://img.shields.io/badge/Warehouse-BigQuery-4285F4)
![Pub/Sub](https://img.shields.io/badge/Streaming-Pub%2FSub-4285F4)
![Dask](https://img.shields.io/badge/Scale-Dask-FC6E6B)
![FastAPI](https://img.shields.io/badge/API-FastAPI-009688)
![MCP](https://img.shields.io/badge/LLM-MCP%20Server-000000)
![GCP](https://img.shields.io/badge/Cloud-GCP-4285F4)
![Terraform](https://img.shields.io/badge/IaC-Terraform-7B42BC)
![Tests](https://img.shields.io/badge/tests-passing-brightgreen)

![FreshCast demo](docs/demo.gif)

## The console

FreshCast's serving layer is an interactive 3D console (`streamlit_app.py`):

- **Live sidebar filters** — date range, categories, SKUs, stores and a
  minimum-forecast threshold sit on top of the demo-run controls (stores,
  history days, seed, fault scenario); every chart, table and KPI re-renders
  instantly.
- **KPI cards with deltas** — forecast units vs. actual demand, forecast
  WAPE, stores and SKUs in view, and the gate's quarantine share alongside
  its flagged share.
- **Animated charts** — Plotly `animation_frame` views: daily demand by
  category and a cumulative forecast race by SKU you can play.
- **3D demand space** — a rotatable `Scatter3d` of every forecast in
  date × store × units space, and a SKU × date **surface terrain** of
  forecast units (drag to orbit, scroll to zoom).
- **The gate, visible** — gate status, per-slice trust scores and the
  quarantine queue follow the chosen fault scenario; a schema-drift run
  quarantines its forecast instead of shipping it.
- **Dark UI** — gradient hero header, glass KPI cards and a custom
  dark theme (`.streamlit/config.toml` + inline CSS).

---

## The problem

Grocery food waste is a huge cost — to grocers' margins and to the planet. The fix is ordering and producing exactly as much as will sell, which comes down to one thing: **an accurate, trustworthy demand forecast, refreshed several times a day, per store, per SKU.**

But forecasts are only as good as the data feeding them. A store that stops reporting sales, a promo miscoded as organic demand, a delivery feed that silently changes schema — any of these quietly poisons the forecast. Most pipelines ship that forecast anyway. **FreshCast doesn't.**

## The differentiator: a forecast gate

Between transformation and serving sits a **data-quality gate** that runs contract, freshness, volume, and distribution-drift checks on every feed, then issues a per-run *trustworthy?* verdict. If a store/SKU's inputs fail, its forecast is **quarantined, not shipped** — surfaced to an operator instead of silently corrupting an order.

This is the piece a typical forecasting demo skips. It comes straight from a QA/SDET discipline: **catch the bad data before it reaches a decision.** In grocery terms, that's the difference between a full shelf and a dumpster of thrown-out produce.

---

## The Data Engineering lifecycle, on Guac's stack

FreshCast is organized around the lifecycle from *Fundamentals of Data Engineering* — generation → ingestion → storage → transformation → serving — with data quality and orchestration as the undercurrents running through all of it.

| Stage | What it does here | Tool |
|-------|-------------------|------|
| **Generation** | Synthetic generator emits POS transactions, inventory snapshots, deliveries, and shrink events for ~100 stores × thousands of SKUs, with realistic seasonality, promos, and injectable data faults | Python → Pub/Sub |
| **Ingestion** | Streaming subscriber + batch backfill; handles late, duplicate, and malformed events; dead-letters what it can't parse | Pub/Sub → Dagster assets |
| **Storage** | Medallion layers: `raw` landing → `clean` conformed → `mart` forecast-ready | BigQuery (analytics) + Postgres (serving/app state) |
| **Transformation** | Feature engineering at scale — rolling demand, day-of-week/seasonal signals, promo lift, price elasticity — partitioned across stores | Dask |
| **🔒 Forecast gate** | Contracts + freshness + volume + drift checks → per-run trust verdict; failing slices are quarantined | Great Expectations + Dagster asset checks |
| **Serving** | Forecasts exposed to the app layer and to LLMs | FastAPI + MCP server |

---

## Architecture

```
                        ┌─────────────────────────────┐
                        │   Synthetic data generator   │
                        │  (POS, inventory, deliveries, │
                        │   shrink — with fault switch) │
                        └───────────────┬──────────────┘
                                        │  Pub/Sub topics
                                        ▼
        ┌───────────────────────────────────────────────────────┐
        │                    DAGSTER (orchestration)             │
        │                                                        │
        │   ingest ──► BigQuery.raw ──► BigQuery.clean           │
        │                                    │                   │
        │                                    ▼                   │
        │                        Dask feature pipeline           │
        │                                    │                   │
        │                                    ▼                   │
        │                        ╔═══════════════════╗           │
        │                        ║   FORECAST GATE    ║  ◄── the  │
        │                        ║ contracts·freshness║      QA   │
        │                        ║ ·volume·drift      ║     layer │
        │                        ╚═════════╤═════════╝           │
        │                    pass │         │ fail               │
        │                         ▼         ▼                    │
        │                 forecast model   quarantine            │
        │                 (baseline +      + operator alert      │
        │                  LightGBM)                             │
        │                         │                              │
        └─────────────────────────┼──────────────────────────────┘
                                  ▼
                    BigQuery.mart + Postgres
                                  │
                 ┌────────────────┴────────────────┐
                 ▼                                  ▼
          FastAPI endpoints                   MCP server
      (forecasts, trust status)         (LLM tool-use: ask
                                         "what am I over-ordering
                                          in store 12 this week?")
```

---

## Tech stack

| Layer | Choice |
|-------|--------|
| Language | Python 3.11 |
| Orchestration | **Dagster** (assets + asset checks) |
| Streaming | **Google Pub/Sub** |
| Warehouse | **BigQuery** |
| Serving DB | **Postgres** |
| Scale compute | **Dask** |
| Data quality | **Great Expectations** + custom drift detection (Isolation Forest) |
| Forecasting | Baseline (seasonal naive) + **LightGBM** |
| API | **FastAPI** |
| Console | **Streamlit + Plotly** (animated + 3D) |
| LLM interface | **MCP server** (tool-use over forecasts) |
| IaC | **Terraform** |
| Containers | **Docker** |
| CI | GitHub Actions (tests + gate enforcement) |

Deliberately Guac's stack, not a generic one — this is meant to be *their* lifecycle, built on *their* tools.

---

## Project structure

```
freshcast/
├── generator/            # synthetic multi-store data + fault injection
│   ├── emit.py
│   └── faults.py         # freshness drop, schema drift, promo mislabel
├── ingest/               # Pub/Sub subscribers + batch backfill
│   ├── stream.py
│   └── deadletter.py
├── warehouse/            # BigQuery DDL + medallion transforms
│   ├── raw/
│   ├── clean/
│   └── mart/
├── features/             # Dask feature pipeline
│   └── build_features.py
├── quality/              # ⭐ the forecast gate
│   ├── contracts.yml     # per-feed schema + expectations
│   ├── freshness.py
│   ├── drift.py          # distribution + volume drift
│   └── verdict.py        # per-run trust score → pass/quarantine
├── forecast/
│   ├── baseline.py
│   └── lgbm.py
├── orchestration/        # Dagster assets + asset checks + schedules
│   └── definitions.py
├── serving/
│   ├── api.py            # FastAPI
│   └── mcp_server.py     # MCP tool-use over forecasts
├── infra/                # Terraform (Pub/Sub, BigQuery, Cloud Run)
├── tests/                # pytest — gate logic, contracts, transforms
├── docker/
└── .github/workflows/ci.yml
```

---

## The forecast gate, in detail

Every run, before a forecast ships, each store/SKU slice must clear four checks:

1. **Contract** — schema, types, and nullability match the declared contract for that feed (`quality/contracts.yml`).
2. **Freshness** — every expected store reported within its SLA window. A store that went dark is caught, not averaged over.
3. **Volume** — today's row/transaction counts sit within an expected band vs. trailing history. A 10× spike or a collapse is flagged.
4. **Drift** — the demand distribution hasn't shifted in a way that looks like a labeling error rather than real behavior (Isolation Forest over feature vectors).

Each check returns `ok=1.0 / warn=0.5 / fail=0.0`. The slice's **trust score** gates the forecast:

- **Pass** → forecast ships to `mart` + Postgres.
- **Warn** → forecast ships, flagged for review.
- **Fail** → forecast **quarantined**; last-known-good is held and an operator alert is raised.

CI runs the gate against a seeded fault fixture, so a regression that would let bad data through **fails the build.**

---

## MCP server

The MCP server exposes forecasts as LLM tools, so an operator (or an agent) can ask in plain language and get forecast-backed answers:

- `get_forecast(store_id, sku, horizon)` — predicted units + confidence.
- `over_ordering_risk(store_id, week)` — SKUs where on-hand + on-order exceeds forecast demand.
- `trust_status(store_id)` — which of this store's feeds are currently quarantined and why.

This maps directly to Guac's brief of exposing data and systems to LLMs via MCP — and it makes the *trust* layer visible to the person making the ordering decision.

---

## Quickstart

```bash
# 1. Clone + install
git clone https://github.com/sajansshergill/freshcast.git
cd freshcast
pip install -r requirements.txt

# 2. Spin up local infra (Pub/Sub emulator, Postgres)
docker compose up -d

# 3. Generate a clean run
python -m generator.emit --stores 100 --days 30

# 4. Run the Dagster pipeline
dagster dev
# open http://localhost:3000 → materialize assets

# 5. Break something on purpose and watch the gate catch it
python -m generator.emit --stores 100 --days 30 --fault schema_drift
# → the affected slices are quarantined, not forecast

# 6. Query forecasts
uvicorn serving.api:app --reload
curl localhost:8000/forecast?store_id=12&sku=BANANA_ORG

# 7. Open the operator dashboard
open http://localhost:8000/dashboard

# Or run the Streamlit dashboard
streamlit run streamlit_app.py
```

---

## Streamlit Deploy

The repository includes a root `streamlit_app.py`, so Streamlit Cloud can
auto-detect the app.

1. Push this repo to GitHub.
2. In Streamlit Cloud, choose **New app**.
3. Select `sajansshergill/freshcast`.
4. Set the main file path to `streamlit_app.py`.
5. Deploy.

The app generates demo feeds in memory, runs the feature/model/gate path, and
renders the dashboard without needing committed parquet data.

---

## What this demonstrates

- **ETL at scale** across streaming + batch, orchestrated with Dagster, partitioned with Dask — the "billions of rows, multiple times a day" shape.
- **Modeling a new customer's data** from raw integration to forecast-ready — the medallion path from `raw` to `mart`.
- **Data quality as a first-class gate**, not a bolt-on — the reliability discipline a QA/SDET background brings to a forecasting system.
- **Serving to both an app and to LLMs** — FastAPI + an MCP server.
- **IaC + containers on GCP** — Terraform + Docker + Cloud Run.

The one-line pitch: *the same demand-forecasting lifecycle Guac runs, built on Guac's stack, with the data-quality layer that keeps a bad feed from turning into thrown-out inventory.*

---

## Roadmap

- [ ] Backfill + replay from Pub/Sub for reprocessing historical windows
- [ ] Forecast accuracy tracking (WAPE / bias) per store/SKU over time
- [ ] Auto-tuning the gate's thresholds from trailing false-positive rates
- [x] Operator dashboard (forecast health, quarantine queue, over-ordering risk)
- [ ] Cost panel: BigQuery bytes scanned + Dask cluster time per run

---

*Built by Sajan Shergill — QA/SDET-turned-data-engineer. The thing I build that others skip: the test coverage on the data itself.*
