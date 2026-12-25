# Retail Lakehouse

MercaNova is a fictional supermarket chain with a familiar problem: tills send the same ticket twice, prices change without notice and customer data is personal. This project turns those files into a **star schema that can be trusted**, with PySpark and Delta Lake.

It runs on a laptop with one command, and the same code runs as a job on Azure Databricks. **All the data is synthetic**, with errors planted on purpose, so every check can be measured: what is planted must be caught.

![Console output of a full run, with planted and caught errors](docs/run.png)

## How it works

```mermaid
flowchart LR
    A[Tickets<br/>JSON] --> B
    P[Products, customers,<br/>stores CSV] --> B
    B[(Bronze<br/>as it arrived)] --> C{Quality<br/>rules}
    C -- valid --> S[(Silver<br/>typed, unique,<br/>pseudonymised)]
    C -- rejected --> Q[(Quarantine<br/>with the reason)]
    S --> G{Gate<br/>1% limit}
    Q --> G
    G -- pass --> O[(Gold<br/>star schema)]
```

| Layer | Tables | What happens |
|---|---|---|
| Bronze | `tickets`, `products`, `customers`, `stores` | Only new files are read. Rows are appended untouched, with their origin and load time |
| Silver | `sales_lines`, `products`, `customers`, `stores` | Types, rules, deduplication, price history and protection of personal data |
| Silver | `quarantine`, `quality_log` | Every rejected row with its reasons, and the quality of each load |
| Gold | `fact_sales`, `dim_product`, `dim_customer`, `dim_store`, `dim_date` | One fact row per ticket line, clustered by date and store |

## Price history

Prices go up. If a sale from July is compared with the price of September, the difference looks like a discount that nobody gave.

![Discount by category, with and without price history](docs/price-history.png)

The product dimension keeps every price with its dates (SCD type 2), and each sale points to the version that was valid at that moment. The real discount is about 1.6% in every category. With the current price only, it would look like up to 6.2%.

## Design decisions

- **Late changes find their place.** Price history is rebuilt from the date of each change, not from the order of arrival. A change that arrives weeks late splits the right version and corrects the sales it affects.
- **Safe to run again.** Checkpoints skip files already read, and `MERGE` by ticket and line makes repeated loads harmless.
- **Nothing disappears.** A bad row goes to quarantine with its original content and the rules it failed. A value that cannot be checked counts as a failure.
- **Bad days stop before gold.** If more than 1% of the lines are rejected, the run fails and analysts keep the last good version.
- **Personal data stays in bronze.** Names and phones are dropped, emails become a keyed code (HMAC-SHA256), and birth dates and postal codes are reduced to age bands and provinces. This is pseudonymisation, so access to bronze and to the key must be restricted.
- **Gold is rebuilt on every run.** At this size it is the simplest way to be correct. Each table is replaced atomically and keeps its previous versions.

Rules are plain SQL conditions, in the same form as Databricks expectations:

```python
"tickets": {
    "ticket_id_present": "ticket_id IS NOT NULL",
    "amount_matches_type": "(type = 'SALE' AND amount >= 0) OR (type = 'RETURN' AND amount <= 0)",
    ...
}
```

## Run it

You need Python 3.11 or later and Java 17 or 21. The first run downloads the Delta Lake libraries.

```bash
git clone https://github.com/alemoorales2/retail-lakehouse.git
cd retail-lakehouse
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
retail-lakehouse
pytest
```

Files and tables are written to `data/`. Run `retail-lakehouse` again and no row is added; delete the folder to start from zero. The queries in [`sql/`](sql/) answer sales questions on the star schema.

The tests cover each rule on small tables and the full pipeline on generated data: planted errors against caught errors, repeated runs, late price changes, a blocked gate, the price applied to each sale and a search for personal data in every silver and gold table.

## Databricks

[`databricks.yml`](databricks.yml) defines one serverless job with a task per layer, retries, a nightly schedule and two targets. Development generates its own synthetic files, and production runs as a service principal. Each target needs an existing catalog and a secret scope with the key `pii-key`.

```bash
databricks bundle deploy --target dev
databricks bundle run lakehouse --target dev
```

![Job run on Azure Databricks, with its five tasks completed](docs/databricks-run.png)

The development target has run on Azure Databricks, with serverless compute and Unity Catalog. The result is the same as on a laptop: 93,333 sales lines, 387 price versions and every planted error caught. The figures and the chart above come from the local run.

The repository implements the core of a larger lakehouse design for MercaNova, where managed services take over some of the pieces:

| This repository | Full design on Azure Databricks |
|---|---|
| Structured Streaming over files, with `availableNow` | Auto Loader, Event Hubs and Lakeflow Connect |
| Rules and quarantine in PySpark | Expectations in Lakeflow declarative pipelines |
| SCD type 2 with window functions and `MERGE` | `AUTO CDC INTO ... STORED AS SCD TYPE 2` |
| Pseudonymisation in the pipeline | Also Unity Catalog policies, by role |

## Contents

```
src/retail_lakehouse/   generator, layers, rules, price history and command line
sql/                    sales queries on the star schema
tests/                  rules, end to end and incremental loads
docs/                   images and the script that makes them
databricks.yml          job and targets for Databricks
```

---

MercaNova and every customer, supplier and sale are fictional. Built with generative AI as coding support.

Code under the [MIT License](LICENSE).
