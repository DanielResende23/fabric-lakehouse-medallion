# Medallion Lakehouse on Microsoft Fabric: e-commerce revenue leakage

[![ci](https://github.com/DanielResende23/fabric-lakehouse-medallion/actions/workflows/ci.yml/badge.svg)](https://github.com/DanielResende23/fabric-lakehouse-medallion/actions/workflows/ci.yml)

[🇧🇷 Português](README.md) · 🇺🇸 English

End-to-end **Microsoft Fabric** project: public e-commerce data ingested into **Bronze**, cleaned and quality-checked in **Silver**, modeled as a **star schema** in **Gold** with PySpark notebooks, and served by a **Direct Lake semantic model** versioned as **PBIP/TMDL** and prepared for **Copilot**. Everything lives in Git: the DEV workspace syncs through Fabric **Git integration**, and the `scripts/nb_fw_deploy_from_github.ipynb` notebook publishes the `/fabric` folder to a workspace through the REST API. A DEV → TST → PRD **deployment pipeline** is planned but not created yet.

The semantic layer is in Brazilian Portuguese (the business audience) with an **en-US translation** for tables and measures; the technical layers (lakehouses, tables, columns, notebooks) are in English.

The business question: how much a marketplace loses to canceled orders, unavailable items and late deliveries.

Sister project: [databricks-delta-unity-catalog](https://github.com/DanielResende23/databricks-delta-unity-catalog), the same medallion architecture on another platform (Databricks, Delta Lake, Unity Catalog, Lakeflow) and with another dataset (New York City taxi trips).

---

## Business problem

[Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) is a Brazilian marketplace connecting small merchants to large sales channels. The public dataset has **~100k orders (Sep/2016 to Oct/2018)** with real (anonymized) items, payments, deliveries and customer reviews.

In online retail, loss is not only shrinkage: it is **revenue that never materializes** and **customers who do not come back**. The project answers:

1. **How much revenue is lost** to canceled or unavailable orders, and in which categories?
2. **What is the delivery service level**: how many orders arrive after the promised date, where, and from which sellers?
3. **Do late deliveries hurt satisfaction?** Average review score on time vs. late.
4. **How heavy is freight** relative to product value, by region?

| KPI | Measure (pt-BR / en-US) | Rule |
|---|---|---|
| Lost revenue | `Receita Perdida` / *Lost Revenue* | Product + freight of *Canceled* or *Unavailable* orders |
| Service level | `% Pedidos Atrasados` / *% Late Orders* | Delivered after the estimated date; base = delivered orders |
| Satisfaction | `Nota Média de Avaliação` / *Average Review Score* | Score 1-5; negative = 1 or 2 |
| Logistics cost | `% Frete sobre Produtos` / *% Freight over Product* | Freight / product value |

## Architecture

```mermaid
flowchart LR
    subgraph src[Source]
        csv[9 Olist CSVs<br/>Kaggle, CC BY-NC-SA]
    end
    subgraph fabric[Microsoft Fabric · one workspace per environment]
        direction LR
        pl{{pl_daily_load_olist<br/>Data Pipeline}}
        subgraph bronze[lh_bronze]
            files["Files/landing/olist"]
            b[(olist.*<br/>raw text<br/>snapshot per batch)]
        end
        subgraph silver[lh_silver]
            s[(commercial.*<br/>typed, cleaned, MERGE)]
            fw[(framework.etl_run_log<br/>framework.dq_result)]
            q[(quarantine.*)]
        end
        subgraph gold[lh_gold]
            g[(commercial.dim_* / fact_*<br/>shared.dim_date<br/>V-Order)]
        end
        sm[[Olist Vendas e Perdas<br/>Direct Lake on OneLake model]]
        rpt[PBIR report]
        cop[Copilot / Data Agent]
    end
    csv -->|upload or Kaggle API<br/>secret in Key Vault| files
    files -->|nb_bronze_ingest_olist| b
    b -->|nb_silver_load_commercial<br/>DQ rules| s
    b -.->|failed rows| q
    s -->|nb_gold_build_star_schema<br/>integrity tests| g
    g -->|framing<br/>nb_gold_refresh_semantic_model| sm
    sm --> rpt
    sm --> cop
    pl -.->|orchestrates| b & s & g & sm
```

| Layer | Item | Content | Load pattern |
|---|---|---|---|
| Bronze | `lh_bronze.olist` | 9 tables, all columns as string, `dp_` lineage columns | Append per batch, partitioned by ingestion date, idempotent `replaceWhere` |
| Silver | `lh_silver.commercial` | 8 clean, typed entities (`sales_order`, `customer`, ...) | `MERGE` on natural key with `dp_row_hash` change detection |
| Gold | `lh_gold.commercial`, `lh_gold.shared` | 6 dimensions, 3 facts | Overwrite, only after integrity and reconciliation tests pass |
| Semantic | `Olist Vendas e Perdas` | Direct Lake on OneLake, 39 DAX measures | Framing at the end of the pipeline |

## Dimensional model (Gold)

```mermaid
erDiagram
    dim_date ||--o{ fact_sales : purchase_date_key
    dim_date ||--o{ fact_order : "purchase_date_key (+ delivered, inactive)"
    dim_date ||--o{ fact_payment : purchase_date_key
    dim_customer ||--o{ fact_sales : customer_key
    dim_customer ||--o{ fact_order : customer_key
    dim_customer ||--o{ fact_payment : customer_key
    dim_order_status ||--o{ fact_sales : order_status_key
    dim_order_status ||--o{ fact_order : order_status_key
    dim_order_status ||--o{ fact_payment : order_status_key
    dim_seller ||--o{ fact_sales : seller_key
    dim_product ||--o{ fact_sales : product_key
    dim_payment_type ||--o{ fact_payment : payment_type_key

    fact_sales {
        string order_id
        int order_item_number
        decimal item_price_amount
        decimal freight_amount
        decimal gross_amount
        boolean is_late
        boolean is_lost
    }
    fact_order {
        string order_id
        int item_count
        decimal order_amount
        int delivery_days
        int delay_days
        boolean is_late
        boolean is_lost
        int review_score
    }
    fact_payment {
        string order_id
        int payment_sequential
        int installment_count
        decimal payment_amount
    }
```

| Model table (pt-BR / en-US) | Gold | Grain |
|---|---|---|
| Vendas / *Sales* | `commercial.fact_sales` | Order item |
| Pedidos / *Orders* | `commercial.fact_order` | Order (accumulating snapshot of the order lifecycle) |
| Pagamentos / *Payments* | `commercial.fact_payment` | Order payment |
| Calendário / *Calendar* | `shared.dim_date` | Day |
| Cliente, Vendedor, Produto, Status do Pedido, Forma de Pagamento | `commercial.dim_*` | 1 row per member + unknown (`-1`) |

## Modeling decisions

Architecture Decision Records in [`docs/decisions`](docs/decisions) (Portuguese):

- [**0001**](docs/decisions/0001-lakehouse-por-camada.md) **One lakehouse per layer** with schemas per source system/domain. Notebooks have **no default lakehouse**: OneLake paths are resolved from the lakehouse name in the running workspace, so the same code runs in DEV, TST and PRD with no deployment rules.
- [**0002**](docs/decisions/0002-modelagem-gold.md) **Three facts at their natural grain** (order item, order as an accumulating snapshot, payment) sharing conformed dimensions, instead of one wide fact that would double-count orders and reviews. Delivery flags are copied to the item fact so lateness can be sliced by seller and category without fact-to-fact relationships. **`BIGINT` surrogate keys from `xxhash64`** of the natural key (stable across full reloads, collisions checked on every run), an **unknown member `-1`** in every dimension, and nullable optional date keys so the calendar stays contiguous for time intelligence. **"What counts as a loss" lives in one place**: the Gold status dimension groups statuses into *Completed / In progress / Lost*; DAX only consumes it.
- [**0003**](docs/decisions/0003-cargas-e-idempotencia.md) **Idempotent, traceable loads**: the pipeline `RunId` becomes `dp_batch_id` in every layer, in the run log and in data-quality results.
- [**0004**](docs/decisions/0004-direct-lake-on-onelake.md) **Direct Lake on OneLake** (no silent DirectQuery fallback), V-Order writes and weekly `OPTIMIZE → reframe → VACUUM`. A Semantic Link notebook **rebinds the model** to the Gold lakehouse of whatever workspace it runs in, then triggers framing.

## AI-ready semantic model

[`fabric/Olist Vendas e Perdas.SemanticModel`](fabric/Olist%20Vendas%20e%20Perdas.SemanticModel/definition) in TMDL:

- Business names in pt-BR, with an **en-US translation** (`cultures/en-US.tmdl`) for tables and measures.
- **Descriptions on every table, visible column and measure**, with grain, unit and exclusions.
- Hidden technical keys, `summarizeBy: none` on codes and years, `sortByColumn` on months and weekdays, `dataCategory` on city, state, ZIP code and coordinates.
- Calendar marked as date table, no Auto date/time, `discourageImplicitMeasures` on.
- Measures in display folders (`01 Base`, `02 Tempo`, `04 Percentuais`) with PY, PM, Δ% and YTD variants of the main KPIs; explicit `DIVIDE`, `KEEPFILTERS` and `USERELATIONSHIP`.
- Copilot kit in [`docs/copilot`](docs/copilot): AI instructions with a business glossary, verified answers and [15 test questions](docs/copilot/test-questions.md).
- The TMDL in Git carries **zeroed GUIDs** (placeholders) in the `OneLake_Gold` expression: they are example IDs, not a real workspace. The model only reads data after the last pipeline step (`nb_gold_refresh_semantic_model`) rebinds it to the `lh_gold` of the workspace it lives in.

## Data quality

Rules are declared in code (`DqRule`), results go to `lh_silver.framework.dq_result`, failed rows to `lh_silver.quarantine.*`, and Gold is only published when it reconciles with Silver. Rules and known dataset issues in [`docs/data-quality.md`](docs/data-quality.md) (Portuguese).

## CI/CD

The DEV workspace is connected to this repository (folder `/fabric`) through **Fabric Git integration**. Alternatively, `scripts/nb_fw_deploy_from_github.ipynb` publishes the `/fabric` items to a workspace through the Fabric REST API. The DEV → TST → PRD deployment pipeline has not been created yet: the planned design (no deployment rules, thanks to the notebook rebind) and the promotion checklist are in [`docs/cicd.md`](docs/cicd.md).

**Quality CI** ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)), with no Fabric capacity, on pushes to `main` and on pull requests:

- Valid JSON in every item (PBIR, `.platform`, pipeline, notebooks); a structural TMDL check (indentation, declarations, unique names, `sortByColumn`, relationships and DAX `Table[Field]` references); every field used by the report exists in the model ([`ci/check_fabric_items.py`](ci/check_fabric_items.py)). There is no official TMDL parser outside .NET, so this check is a custom script.
- `ruff` on the PySpark notebooks, handling the `%run nb_fw_utils` magic ([`ci/lint_notebooks.py`](ci/lint_notebooks.py)).
- `pytest` ([`tests/`](tests)): the `DqRule` rules are read from the Silver notebook itself and evaluated (DuckDB) on a tiny Olist-shaped sample, and the Gold vs. Silver reconciliation is reproduced in pandas. The tests cover the rule logic, not execution on Fabric.

## Repository structure

```
fabric/                                   # folder connected to Fabric Git integration
├── lh_bronze.Lakehouse/ lh_silver.Lakehouse/ lh_gold.Lakehouse/
├── nb_fw_utils.Notebook/                 # OneLake paths, Delta writes, MERGE, run log, DQ
├── nb_bronze_ingest_olist.Notebook/
├── nb_silver_load_commercial.Notebook/
├── nb_gold_build_star_schema.Notebook/
├── nb_gold_refresh_semantic_model.Notebook/
├── nb_fw_maintain_tables.Notebook/       # OPTIMIZE VORDER -> framing -> VACUUM
├── pl_daily_load_olist.DataPipeline/
├── Olist Vendas e Perdas.SemanticModel/  # TMDL, Direct Lake on OneLake
├── Olist Vendas e Perdas.Report/         # PBIR, thin report
└── Olist Vendas e Perdas.pbip
scripts/
└── nb_fw_deploy_from_github.ipynb        # publishes the /fabric folder to a workspace through the REST API
ci/                                       # static validation of the Fabric items and notebook lint
tests/                                    # pytest: DQ rules and Gold reconciliation
docs/
├── decisions/  copilot/  img/
├── cicd.md
└── data-quality.md
```

### `scripts/`

[`scripts/nb_fw_deploy_from_github.ipynb`](scripts/nb_fw_deploy_from_github.ipynb) is a Fabric notebook that publishes the `/fabric` items to a workspace through the Fabric REST API, as an alternative to Git integration (for tenants where GitHub sync is not enabled). It is idempotent (creates missing items and updates the definition of existing ones) and runs in two stages: `stage = "base"` (lakehouses with schemas, notebooks and pipeline) and `stage = "model"` (Direct Lake semantic model and report), replacing the zeroed GUIDs in the TMDL with the target workspace and `lh_gold`.

## Screenshots

First end-to-end run on a Fabric trial capacity, with the workspace connected to this repository through Git integration.

**"Perdas no E-commerce" report** on the Direct Lake model: BRL 15.8M gross revenue, 0.7% lost to cancellations and unavailability, 6.8% of delivered orders late, and the average review score drops from ~4.3 (on time) to ~2.3 (late).

![Report](docs/img/05-report.jpg)

**`pl_daily_load_olist`**: Bronze, Silver, Gold, then model rebind and framing. The first Gold attempt hit the trial capacity's concurrent Spark session limit (HTTP 430) and the activity retry handled it.

![Pipeline run](docs/img/02-pipeline-run.jpg)

**Workspace lineage**: `lh_gold` → Direct Lake model → report, with the workspace synced to the `main` branch.

![Workspace lineage](docs/img/01-workspace-lineage.jpg)

**`lh_gold` with schemas** `commercial` (dimensions and facts) and `shared` (`dim_date`), written by the notebooks through OneLake paths.

![lh_gold schemas](docs/img/03-lakehouse-schemas.jpg)

**Semantic model** as a star schema: three facts (Sales, Orders, Payments) and conformed dimensions, with hidden technical keys.

![Semantic model](docs/img/04-semantic-model.jpg)

## Stack

Microsoft Fabric (Lakehouse, Data Pipeline, PySpark/Delta Lake notebooks, Direct Lake, Git integration, Fabric REST API) · Power BI (PBIP, TMDL, PBIR, DAX) · Semantic Link · Copilot · GitHub Actions (ruff, pytest, DuckDB).

## License and data

Code under [MIT](LICENSE). Data is **not** included in this repository: the *Brazilian E-Commerce Public Dataset by Olist* is distributed on Kaggle under [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/), with attribution to Olist.

---

**Daniel Resende** · Analytics Engineer · [Portfolio](https://danielresende23.github.io/Portfolio) · [LinkedIn](https://www.linkedin.com/in/daniel-resend/)
