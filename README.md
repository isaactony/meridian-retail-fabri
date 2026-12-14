# Meridian Retail Co. — Microsoft Fabric medallion project

An end-to-end retail analytics project on Microsoft Fabric for **Meridian Retail Co.**, a fictional
multi-channel retailer (stores and online) with sales from 2023 to 2025.

Raw CSVs → **bronze** → **silver** (cleaned, with a data-quality check) → **gold** (star schema)
→ **Direct Lake semantic model** → **Power BI report**. A deployment pipeline promotes the work through
Dev → Test → Prod workspaces. The Prod pipeline runs every morning, and an Activator rule emails when a run fails.

![Executive overview](images/02_executive_overview.jpg)

## Repository layout

| Path | What it is |
|---|---|
| `generate_data.py` | Builds the fictional raw dataset (`data/raw/*.csv`), deliberately messy: duplicates, mixed date formats, orphan orders, prices stored as text |
| `data/raw/` | The generated source files |
| `build_notebooks.py`, `build_model_notebook.py` | Generate the Fabric notebooks in `notebooks/` from code |
| `notebooks/` | `01_bronze_ingest`, `02_silver_clean`, `03_gold_star_schema`, `04_semantic_model` (Jupyter format) |
| `fabric/` | Fabric item definitions exported from the workspace (notebooks, pipeline, variable library, semantic model, report, Activator) in the same layout as Fabric Git integration |
| `devops/` | Pipeline creation script, pipeline JSON, export script and DevOps notes |
| `images/` | Report and DevOps screenshots |

## Fabric items

- **Lakehouses:** `lh_bronze`, `lh_silver`, `lh_gold`
- **Notebooks:** bronze ingest → silver clean → gold star schema → semantic model (built with semantic-link-labs)
- **Semantic model:** *Meridian Retail Model*, Direct Lake over `lh_gold`, with measures for sales, margin, YoY growth, target attainment and return rate
- **Report:** *Meridian Retail Report*, three pages (executive overview, products and stores, customers and returns)
- **Pipeline:** `pl_meridian_daily`, with one retry per step, scheduled daily at 06:00 in Prod
- **Deployment pipeline:** `dp_meridian`, Development → Test → Production
- **Variable library:** `vl_meridian`, with Dev / Test / Prod values for `environment`, `raw_path` and `max_orphan_pct`
- **Activator:** `act_meridian_alerts` (Dev) and `act_meridian_alerts_prod` (Prod), which email on every failed run of `pl_meridian_daily`

## DevOps setup

- **Environments:** Dev, Test and Prod workspaces linked by the `dp_meridian` deployment pipeline. Items auto-bind to
  each stage's own lakehouses and notebooks, and each workspace sets its own active value set in `vl_meridian`.
- **Schedule:** Prod runs every day at 06:00 (UTC+3). Dev and Test are run by hand.
- **Configuration per environment:** notebooks read `vl_meridian` instead of hard-coded paths and thresholds.
- **Data-quality check:** silver stops the run when the share of orphan orders goes above `max_orphan_pct`
  (currently 0.44% against a limit of 2%).
- **Alerting:** Fabric job events go to an Activator rule, which sends an email. This needs no mailbox
  and no extra wiring inside the pipeline. It was tested with a forced failure.
- **Version control:** the tenant this runs in blocks Fabric's built-in Git integration (GitHub is
  disabled by the admin; Azure DevOps needs an Azure subscription). `devops/export_fabric_items.py` exports
  every item definition through the Fabric REST API into `fabric/`, and the result is committed here.

See [devops/README.md](devops/README.md) for details and test results.

## Incremental loads and SCD Type 2 (Dev)

After the first full load, `pl_meridian_incremental` loads only the new daily folders in `lh_bronze/Files/incoming/<date>/`.

- **Watermarks:** each layer keeps its own `etl_watermark` and `etl_load_log` tables, and only handles batches newer than its watermark.
- **Bronze** (`11_bronze_incremental`) appends the new files and tags each row with `_batch_date`.
- **Silver** (`12_silver_merge`) applies the same cleaning rules and upserts with Delta `MERGE`, so late status changes update the existing orders.
- **Gold** (`13_gold_scd2`) turns `dim_customer` and `dim_product` into SCD Type 2 tables with surrogate keys and `valid_from`, `valid_to` and `is_current`. Facts take the key of the version that was current on the order date.
- **Model** (`14_model_surrogate_keys`, run once) moves the relationships to `customer_key` and `product_key`.

To try it, run `python3 generate_increments.py`, run `devops/drop_incoming.py` and `devops/create_incremental.py` from a Fabric notebook, then run the pipeline. Customer C00042 moves from York to Bristol and then to Brighton across the three days.

## Rebuild it

1. `python3 generate_data.py`, then upload `data/raw/` to `lh_bronze` under `Files/raw`.
2. Import the notebooks from `notebooks/`, attach the lakehouses, and create `vl_meridian`.
3. Run `devops/create_pipeline.py` from a Fabric notebook to create `pl_meridian_daily`.
4. Run the pipeline. Notebook 04 builds the semantic model.

All company, customer and product data is fictional.
