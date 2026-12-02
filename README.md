# Medallion Data Quality and Governance Pipeline

A Bronze-Silver-Gold pipeline on Databricks (PySpark, Delta Lake) for the UCI Online Retail dataset.
Eleven data quality rules are measured by **Great Expectations** and **Soda Core** and independently re-counted in plain PySpark.
Rows that break a critical rule are **quarantined** with their reasons. Tables are governed in **Unity Catalog**
(descriptions, ownership and classification tags, lineage). A data quality **scorecard** is published, and a
critical-rule breach fails the run.

> Business roles (owners, stewards) in the governance files are illustrative. The dataset has no real organisation.

## Why this project

Raw retail transactions contain missing identifiers, duplicate rows, zero prices, stock adjustments recorded as
negative sales, and countries that are not countries. Reporting directly on this data would overstate or
distort revenue. This project profiles the problems, defines rules for them, enforces the rules, isolates the bad
rows instead of deleting them, and proves the result with three independent calculations.

## Results (run 20261127043900)

| Metric | Value |
|---|---|
| Rows in the source file | 541,909 |
| Exact duplicate rows removed | 5,268 (0.97%) |
| Rows after deduplication (Silver staged) | 536,641 |
| Rows quarantined (critical rule failures) | 3,015 (0.562%) |
| Clean Silver rows | 533,626 |
| Sales lines in Gold (no cancellations, product codes only) | 522,005 |
| Products / months covered | 3,791 / 13 (Dec 2010 to Dec 2011, last month partial) |
| Total units / total revenue | 5,557,495 / 10,240,921 (dataset currency) |
| Great Expectations, Soda and PySpark agree | 10 of 10 rules |

### Data quality scorecard

| Rule | Dimension | Severity | Rows failed | Pass rate % | Threshold % | Status |
|---|---|---|---|---|---|---|
| values_parseable | Validity | critical | 0 | 100.000 | 99 | PASS |
| invoice_no_not_null | Completeness | critical | 0 | 100.000 | 99 | PASS |
| unit_price_positive | Validity | critical | 2,512 | 99.532 | 99 | PASS |
| invoice_date_in_range | Validity | critical | 0 | 100.000 | 99 | PASS |
| quantity_sign_matches_invoice_type | Consistency | critical | 1,336 | 99.751 | 99 | PASS |
| country_in_reference | Reference data | critical | 503 | 99.906 | 99 | PASS |
| exact_duplicate_rows | Uniqueness | critical | 5,268 | 99.028 | 98 | PASS |
| customer_id_not_null | Completeness | warning | 135,037 | 74.837 | 70 | PASS |
| description_not_null | Completeness | warning | 1,454 | 99.729 | 99 | PASS |
| stock_code_pattern | Consistency | warning | 2,989 | 99.443 | 98 | PASS |
| invoice_stock_key_unique | Uniqueness | warning | 10,619 | 98.021 | 95 | PASS |

![Scorecard](docs/scorecard.png)

A row can break more than one rule, so the quarantine reason counts overlap (3,015 rows in total).

| Quarantine reason(s) | Rows |
|---|---|
| unit_price_positive | 1,176 |
| unit_price_positive and quantity_sign_matches_invoice_type | 1,336 |
| country_in_reference | 503 |
| **Total quarantined** | **3,015** |

Every row with a wrong-signed quantity also has a price of zero or less, which is consistent with stock adjustments being recorded as sales lines.

## Architecture

```mermaid
flowchart TD
    A["online_retail.csv<br/>541,909 rows"] --> B
    subgraph UC["Unity Catalog governance: descriptions, tags, lineage"]
        direction TB
        B["BRONZE<br/>raw text + audit columns"]
        C["SILVER staged<br/>536,641 rows"]
        G["SILVER clean<br/>533,626 rows"]
        H["GOLD<br/>sales tables"]
    end
    B --> C
    C --> D["Data quality engines<br/>Great Expectations, Soda Core, PySpark"]
    D --> E{"Critical rule broken?"}
    E -- yes --> F["QUARANTINE<br/>3,015 rows + reasons"]
    E -- no --> G
    G --> H
    D --> I["GOLD<br/>DQ scorecard"]
    I --> J["Alert: a critical breach fails the run"]
```

| Layer | Tables | What happens |
|---|---|---|
| Bronze | `bronze_retail` | Data stored exactly as received, every column as text, plus audit columns |
| Silver staged | `silver_staged` | Exact duplicates removed, text standardized, types converted with `try_cast`, country aliases mapped, two flag columns added |
| Quality | `dq_rules`, `dq_check_results`, `dq_engine_comparison` | Rule registry, results from each engine, and a three-way comparison |
| Silver clean / quarantine | `silver_retail`, `quarantine_retail` | Rows that pass every critical rule, and rows that break one, with the reasons |
| Gold | `gold_sales_monthly_by_country`, `gold_top_products`, `gold_dq_scorecard`, `gold_dq_dimension_summary`, `gold_run_summary` | Business tables and the quality report |

## Data quality rules

| Rule | Dimension | What it checks | Severity | Threshold % | Why |
|---|---|---|---|---|---|
| values_parseable | Validity | Quantity, InvoiceDate and UnitPrice convert to their data types | critical | 99 | An unparseable value would silently become empty and corrupt revenue |
| invoice_no_not_null | Completeness | InvoiceNo is present | critical | 99 | Every sale line must belong to an invoice |
| unit_price_positive | Validity | UnitPrice > 0 | critical | 99 | Zero or negative prices break revenue; sample rows look like stock adjustments |
| invoice_date_in_range | Validity | InvoiceDate between 2010-12-01 and 2011-12-31 | critical | 99 | Data covers Dec 2010 to Dec 2011; anything else is an entry or load error |
| quantity_sign_matches_invoice_type | Consistency | Sales have Quantity > 0, cancellations (C invoices) have Quantity < 0 | critical | 99 | 1,336 rows have a negative quantity without a C invoice |
| country_in_reference | Reference data | Country exists in the approved country list | critical | 99 | "Unspecified" and "European Community" are not countries |
| exact_duplicate_rows | Uniqueness | Fully identical rows are removed in Silver | critical | 98 | 5,268 exact duplicates inflate sales |
| customer_id_not_null | Completeness | CustomerID is present | warning | 70 | About 25% are guest checkouts, which are legitimate, so rows are kept |
| description_not_null | Completeness | Description is present | warning | 99 | Descriptive field only |
| stock_code_pattern | Consistency | StockCode matches the product pattern | warning | 98 | Postage, fees and similar codes are real business charges, not errors |
| invoice_stock_key_unique | Uniqueness | (InvoiceNo, StockCode) is unique | warning | 95 | Repeated lines for one product on one invoice can be legitimate |

**Critical** rules send failing rows to quarantine, and a breach fails the run. **Warning** rules are measured and reported, and the rows stay.
Thresholds were set from the profiling results and have not yet been tuned over multiple runs.

## Governance

Governance files in `governance/`: business glossary, critical data elements, ownership matrix, data classification,
data dictionary and the rule definitions. Notebook `07` reads the ownership, classification and critical-data-element files
and writes them into Unity Catalog as tags, so the documents and the catalog cannot drift apart. `silver_retail` also enforces `NOT NULL` on `InvoiceNo` and a `CHECK (UnitPrice > 0)` constraint, so rows that break these rules cannot be written to the validated table.

![Lineage](docs/lineage.png)
![Tags and descriptions](docs/uc_tags.png)

## How the results were verified

1. Profiling (`scripts/explore.py`) found the issues before any rule was written (`docs/data_profile.md`).
2. Great Expectations, Soda Core and PySpark independently counted the failing rows of every rule. The pipeline stops if they
   disagree on a critical rule. They agreed on all ten.
3. `scripts/check_gold_total.py` rebuilds the row counts, units, revenue, product count and month count straight from the Excel
   file with pandas only. Notebook `07` compares the Databricks Gold tables with those numbers before it changes anything.
4. Assertions check that staged rows equal quarantined plus clean rows, and that quarantine reason counts equal the rule counts.

## Repository layout

```
notebooks/    01_bronze, 02_silver_clean, 03_dq_great_expectations, 04_dq_soda,
              05_crosscheck_quarantine, 06_gold, 07_unity_catalog_governance
sodacl/       checks.yml (Soda checks as configuration)
governance/   glossary, critical data elements, ownership, classification, dictionary, rules, reference countries
scripts/      explore.py, prepare_data.py, check_ref.py, check_governance.py, check_gold_total.py
docs/         data_profile.md and screenshots
```

## How to run

1. Download the UCI Online Retail dataset (dataset id 352) into `data/`. Raw data is not committed.
2. `pip install -r requirements.txt`, then `python scripts/prepare_data.py` to create `data/online_retail.csv`.
3. In Databricks Free Edition create the schema `workspace.dq_pipeline` and a volume `raw_files`. Upload `online_retail.csv`,
   `governance/ref_country.csv`, `governance/data_ownership_matrix.csv`, `governance/data_classification.csv`,
   `governance/critical_data_elements.csv` and `sodacl/checks.yml`.
4. Import and run the notebooks in order, 01 to 07, on serverless compute.
5. Optional: `python scripts/check_governance.py` and `python scripts/check_gold_total.py`.

## Design decisions

- **Bronze reads everything as text**, so bad values stay visible instead of silently becoming empty.
- **Exact duplicates are removed before cleaning**, so the count matches the raw profiling (5,268).
- **try_cast instead of cast**: serverless compute runs in strict ANSI mode, where a plain cast of a bad value crashes the job.
- **Quarantine instead of delete**: bad rows keep their evidence and reasons, and can be fixed and replayed.
- **Two severities**: missing CustomerID is only a warning, because guest checkouts are legitimate.
- **Three engines**: independent counts expose rule drift. Great Expectations runs on pandas, Soda Core runs on DuckDB over a copy of the same table, and the third count is plain PySpark.
- **Governance as code**: tags are generated from the governance files.

## Limitations and next steps

- Great Expectations and Soda Core run on in-memory copies of the table (pandas and DuckDB) because Spark-based integrations are unreliable on serverless compute. This suits about half a million rows, not billions.
- The alert is a failed notebook run. No email or chat notification is configured.
- The rule thresholds have not been tuned over multiple runs, and there is no scheduled run.
- Owners and stewards are illustrative roles. Collibra and Microsoft Purview were not used.
- Next: schedule the notebooks as a Databricks Job, add drift tracking across runs, and add a quarantine review workflow.

## Author

Saravana Divakaruni, [LinkedIn](https://www.linkedin.com/in/saravanadivakaruni/)
