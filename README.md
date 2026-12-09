
# Medallion Data Quality and Governance Pipeline

An end-to-end Bronze-Silver-Gold data quality pipeline built using Databricks, PySpark, Delta Lake, Great Expectations, Soda Core, and Unity Catalog.

The project processes the UCI Online Retail dataset and demonstrates data profiling, rule-based validation, duplicate handling, exception quarantine, independent validation, data quality scorecards, metadata management, and data governance documentation.

The pipeline uses three validation approaches:
- Great Expectations
- Soda Core
- Independent PySpark validation

Ten executable data quality rules are evaluated across the three validation approaches. An additional duplicate-removal metric is included in the final scorecard, producing eleven reported quality measures.

> **Project context:** This is a portfolio implementation using a public retail dataset. Business owners, data stewards, and custodians listed in the governance artefacts are illustrative roles created for demonstration purposes. They are not verified organisational assignments.

---

## 1. Project Objectives

The objective is to demonstrate how data quality controls and governance metadata can be incorporated into a medallion-style data pipeline.

The project focuses on:

- Profiling raw data to identify quality issues.
- Removing exact duplicate records.
- Standardising text fields and converting data types.
- Implementing rule-based data quality checks.
- Measuring data quality across multiple dimensions.
- Comparing validation results from independent engines.
- Quarantining records that fail critical quality rules.
- Generating curated Gold reporting tables.
- Publishing data quality scorecards.
- Documenting business glossary terms, critical data elements, data classification, ownership roles, and data lineage.

---

## 2. Dataset Information

**Dataset:** UCI Online Retail

**Source:** UCI Machine Learning Repository

**Original records:** 541,909

**Original columns:** 8

**Period covered:** 1 December 2010 to 9 December 2011

The dataset contains transactional retail information, including invoice numbers, product codes, descriptions, quantities, invoice dates, unit prices, customer identifiers, and countries.

The dataset is useful for demonstrating data quality issues such as:

- Missing customer identifiers.
- Missing product descriptions.
- Exact duplicate transactions.
- Zero or negative unit prices.
- Invalid quantity and invoice-type combinations.
- Country values requiring reference validation.
- Non-product stock codes.
- Repeated invoice and stock-code combinations.

Raw dataset files are not committed to this repository. Follow the execution instructions to obtain and prepare the dataset.

---

## 3. Architecture

The solution follows a Bronze-Silver-Gold processing pattern.

```mermaid
flowchart TD
    A["UCI Online Retail Dataset"] --> B["Bronze Layer"]
    B --> C["Silver Staging"]
    C --> D["Data Quality Validation"]

    D --> E["Great Expectations"]
    D --> F["Soda Core"]
    D --> G["PySpark Validation"]

    E --> H["Cross-Engine Comparison"]
    F --> H
    G --> H

    H --> I{"Critical rule failures?"}

    I -->|Yes| J["Quarantine Records"]
    I -->|No| K["Clean Silver Records"]

    K --> L["Gold Reporting Tables"]
    K --> M["Unity Catalog Metadata"]

    H --> N["Data Quality Scorecard"]
    L --> O["Independent Reconciliation"]
```

### Bronze Layer

The original dataset is ingested into a Delta table.

The Bronze layer:
- Preserves the original business columns as text.
- Adds audit metadata.
- Captures a pipeline run identifier.
- Records ingestion timestamp and source file information.

### Silver Staging Layer

The Silver staging process:
- Removes exact duplicate records.
- Standardises text fields.
- Converts quantity, date, and price columns to appropriate data types.
- Standardises selected country aliases.
- Generates validation flags for parsing and quantity-sign checks.

### Data Quality Validation

The staged dataset is independently evaluated using three approaches:

| Engine | Implementation |
|---|---|
| Great Expectations | Validates a pandas representation of the staged data |
| Soda Core | Executes SodaCL checks using DuckDB |
| PySpark | Independently calculates rule-failure counts |

The three approaches are designed to compare the results of the same ten executable rules.

### Quarantine and Clean Silver

Records that fail at least one critical rule are written to the quarantine table with their failure reasons.

Records that pass all critical rules are written to the clean Silver table.

Warning-level failures are measured and reported but do not automatically cause records to be quarantined.

### Gold Layer

The Gold layer contains:
- Monthly sales by country.
- Product performance by stock code: revenue, units, and orders for every valid product code. Despite the legacy table name `gold_top_products`, the current implementation does not apply a top-N limit.
- Data quality scorecard.
- Data quality dimension summary.
- Pipeline run summary.

---

## 4. Data Quality Rules and Dimensions

The project implements ten executable validation rules.

### Rule Catalogue

| Rule | Dimension | Severity | Validation |
|---|---|---|---|
| values_parseable | Validity | Critical | Quantity, InvoiceDate, and UnitPrice must be convertible to their expected data types |
| invoice_no_not_null | Completeness | Critical | InvoiceNo must be populated |
| unit_price_positive | Validity | Critical | UnitPrice must be greater than zero |
| invoice_date_in_range | Validity | Critical | InvoiceDate must fall within the defined dataset date range |
| quantity_sign_matches_invoice_type | Consistency | Critical | Sales must have positive quantities and cancellation invoices must have negative quantities |
| country_in_reference | Reference Data | Critical | Country must exist in the approved country reference list |
| customer_id_not_null | Completeness | Warning | CustomerID completeness is measured |
| description_not_null | Completeness | Warning | Product description completeness is measured |
| stock_code_pattern | Consistency | Warning | StockCode is checked against the configured product-code pattern |
| invoice_stock_key_unique | Uniqueness | Warning | Repeated InvoiceNo and StockCode combinations are identified |

### Additional Duplicate-Removal Metric

Exact duplicate rows are removed during Silver staging.

The duplicate-removal result is included as a separate metric in the Gold scorecard.

It is not one of the ten executable rules compared across Great Expectations, Soda Core, and PySpark.

### Data Quality Dimensions Covered

The implemented controls cover:

- Completeness
- Validity
- Consistency
- Uniqueness
- Reference Data

Accuracy and Timeliness are not separately implemented as validation dimensions in this project.

---

## 5. Data Quality Results

The following figures are from the latest successfully validated Databricks run:

**Run ID:** `20261209092618228`

| Metric | Result |
|---|---:|
| Original source records | 541,909 |
| Exact duplicate records removed | 5,268 |
| Records after deduplication / staged | 536,641 |
| Records quarantined | 3,015 |
| Clean Silver records | 533,626 |
| Monthly-country Gold aggregates | 289 |
| Product performance rows | 3,791 |
| Months covered | 13 |
| Total units | 5,557,495 |
| Total revenue | £10,240,921 |
| Gold scorecard measures | 11 |
| Gold scorecard status FAIL count | 0 |

The row-count reconciliation is `536,641 = 3,015 + 533,626`. The quarantine percentage is calculated against the deduplicated staging population: `3,015 / 536,641 × 100 = 0.562%`.

The independent pandas reconciliation passed for total units, revenue (within £5), product count, month count, and the pipeline row-count metrics. Historical scorecards were also verified for runs `20261127043900` and `20261209092618228` (11 scorecard rows and 5 dimension-summary rows per run).

### Additional Databricks verification (9 December 2026)

The following runtime checks were performed against the tested dataset and the two listed pipeline runs:

- All expected table-level and column-level Unity Catalog tag checks returned zero missing-tag rows.
- All ten executable rules had matching failed-row counts across Great Expectations, Soda, and PySpark; every `all_agree` result was `true`.
- Staging contained 536,641 rows, including 5,268 exact duplicates removed from the 541,909 source rows.
- For both runs `20261209092618228` and `20261127043900`, row counts reconciled: 536,641 staged = 3,015 quarantined + 533,626 clean.
- StockCode null checks returned zero nulls in both staging and clean Silver. The warning-level product-code pattern check reported 2,989 failures in staging and 2,954 in clean Silver; these values are retained by design because legitimate non-product charge codes do not necessarily match the product-code pattern.

These checks establish the observed results for the tested data and runs; they are not proof for every possible input or rerun/failure scenario. One implementation limitation remains: the Unity Catalog notebook's tag preflight compares aggregate tag counts rather than verifying each required tag/value against its specific table or column. The tested metadata checks found no missing expected tags, but the preflight logic itself could fail to detect a misplaced or incorrectly valued tag.

### Validation Engine Comparison

In the latest run, Great Expectations and Soda each produced ten rule results, and the preflight checks passed. The cross-engine notebook compares Great Expectations, Soda, and PySpark failure counts for every rule. A disagreement on a critical rule stops the pipeline; warning-rule disagreements are printed for review but do not stop quarantine processing. Do not interpret a successful preflight as proof that every warning-level count matched unless the comparison output confirms it.

The separate duplicate-removal metric is included in the scorecard but is not included in the ten-rule engine comparison.

### Data Quality Scorecard

The final scorecard contains eleven measures:

- Ten executable data quality rules.
- One exact duplicate-removal metric.

The scorecard records:
- Records checked.
- Records failed.
- Pass rate.
- Configured threshold.
- Severity.
- Validation status.
- Engine comparison result, where applicable.

Latest-run Soda results (536,641 staged rows checked per rule):

| Rule | Failed rows | Pass rate | Threshold | Severity | Status |
|---|---:|---:|---:|---|---|
| values_parseable | 0 | 100.000% | 99% | Critical | PASS |
| invoice_no_not_null | 0 | 100.000% | 99% | Critical | PASS |
| unit_price_positive | 2,512 | 99.532% | 99% | Critical | PASS |
| invoice_date_in_range | 0 | 100.000% | 99% | Critical | PASS |
| quantity_sign_matches_invoice_type | 1,336 | 99.751% | 99% | Critical | PASS |
| country_in_reference | 503 | 99.906% | 99% | Critical | PASS |
| customer_id_not_null | 135,037 | 74.837% | 70% | Warning | PASS |
| description_not_null | 1,454 | 99.729% | 99% | Warning | PASS |
| stock_code_pattern | 2,989 | 99.443% | 98% | Warning | PASS |
| invoice_stock_key_unique | 10,619 | 98.021% | 95% | Warning | PASS |

The duplicate-removal measure is separate from these ten rules. The alert demonstration deliberately applies a temporary 100% threshold to `unit_price_positive` to show what a breach would look like; it does not change the configured threshold or fail the run.

A record can violate more than one critical rule. Therefore, individual failure-reason counts can overlap even though each quarantined record is counted only once.

---

## 6. Quarantine and Exception Management

Critical-rule failures are handled through a quarantine process.

The pipeline:
1. Evaluates the critical validation rules.
2. Identifies records that violate one or more critical rules.
3. Creates a failure-reason field.
4. Writes failed records into `quarantine_retail`.
5. Writes passing records into `silver_retail`.
6. Verifies that the staged record count equals the sum of clean and quarantined records.

The quarantine process preserves failed records and their reasons instead of silently deleting them.

Warning-level failures are reported through the quality results but do not automatically trigger quarantine.

---

## 7. Data Governance and Unity Catalog

The repository includes governance artefacts designed to demonstrate metadata-driven data governance.

### Governance Artefacts

| File | Purpose |
|---|---|
| `business_glossary.csv` | Defines business terminology and related data columns |
| `critical_data_elements.csv` | Identifies important fields and links them to quality checks |
| `data_classification.csv` | Documents data classification and handling guidance |
| `data_ownership_matrix.csv` | Documents illustrative owner, steward, and custodian roles |
| `data_dictionary.md` | Describes Silver table fields, types, rules, and classifications |
| `dq_rules.md` | Documents the data quality rule catalogue |
| `ref_country.csv` | Provides the approved country reference values |

### Unity Catalog Implementation

The governance notebook uses the governance files to apply:
- Table descriptions.
- Table-level metadata tags.
- Data domain information.
- Illustrative owner, steward, and custodian role tags.
- Column descriptions.
- Column classification tags.
- Critical Data Element tags.

The notebook also reads metadata back from Unity Catalog and provides queries for inspecting table and column metadata.

The governance implementation is demonstrative. Metadata role tags should not be interpreted as actual access-control grants or verified business ownership assignments.

### Data Lineage

The project includes a lineage visualisation for the documented pipeline.

Databricks lineage can be inspected through the Unity Catalog interface for supported operations and workspace configurations.

The optional system lineage query may not be available in every workspace edition.

---

## 8. Independent Reconciliation

The project includes an independent pandas-based reconciliation script.

File:

`scripts/check_gold_total.py`

The script rebuilds key metrics from the original Excel dataset independently of the Databricks Gold processing.

It verifies:
- Source row count.
- Duplicate-removal count.
- Quarantine count.
- Clean record count.
- Total units.
- Revenue.
- Distinct product count.
- Number of months.

This provides an independent check of the main pipeline outputs.

---

## 9. Repository Structure

```text
medallion-dq-governance-pipeline/
│
├── notebooks/
│   ├── 01_bronze.py
│   ├── 02_silver_clean.py
│   ├── 03_dq_great_expectations.py
│   ├── 04_dq_soda.py
│   ├── 05_crosscheck_quarantine.py
│   ├── 06_gold.py
│   └── 07_unity_catalog_governance.py
│
├── scripts/
│   ├── explore.py
│   ├── prepare_data.py
│   ├── check_ref.py
│   ├── check_governance.py
│   └── check_gold_total.py
│
├── governance/
│   ├── business_glossary.csv
│   ├── critical_data_elements.csv
│   ├── data_classification.csv
│   ├── data_ownership_matrix.csv
│   ├── data_dictionary.md
│   ├── dq_rules.md
│   └── ref_country.csv
│
├── sodacl/
│   └── checks.yml
│
├── docs/
│   ├── data_profile.md
│   ├── lineage.png
│   ├── scorecard.png
│   └── uc_tags.png
│
├── requirements.txt
├── .gitignore
└── README.md
```

---

## 10. Execution Instructions

### Prerequisites

- Databricks workspace with Unity Catalog access.
- Python environment.
- Access to the UCI Online Retail dataset.
- Databricks serverless compute or a compatible compute environment.

### Step 1: Obtain and Prepare the Dataset

Download the UCI Online Retail Excel dataset and place it in the project's `data/` directory.

Install the local Python requirements:

```bash
pip install -r requirements.txt
```

Prepare the CSV:

```bash
python scripts/prepare_data.py
```

This creates:

`data/online_retail.csv`

### Step 2: Configure Databricks

Create the required schema:

`workspace.dq_pipeline`

Create a volume:

`workspace.dq_pipeline.raw_files`

Upload the following files to the volume:
- `online_retail.csv`
- `ref_country.csv`
- `data_ownership_matrix.csv`
- `data_classification.csv`
- `critical_data_elements.csv`
- `checks.yml`

### Step 3: Execute the Notebooks

Import and execute the notebooks in the following order:

1. `01_bronze.py`
2. `02_silver_clean.py`
3. `03_dq_great_expectations.py`
4. `04_dq_soda.py`
5. `05_crosscheck_quarantine.py`
6. `06_gold.py`
7. `07_unity_catalog_governance.py`

The Great Expectations and Soda notebooks install their respective packages as part of execution.

### Step 4: Run Independent Checks

From the project root, execute:

```bash
python scripts/check_governance.py
python scripts/check_ref.py
python scripts/check_gold_total.py
```

---

## 11. Design Decisions

### Bronze as Raw Text

The Bronze layer stores source fields as text to preserve the original values and avoid premature type-conversion failures.

### Duplicate Removal

Exact duplicates are removed before the validation stage, and the number removed is recorded in the pipeline run log.

### Safe Type Conversion

`try_cast` and `try_to_timestamp` are used to handle invalid input values without terminating the entire transformation due to a failed cast.

### Quarantine Instead of Deletion

Records that fail critical validation rules are retained with their failure reasons for investigation and potential remediation.

### Critical and Warning Severity

Critical rules determine whether records are quarantined. Warning rules are measured and reported without automatically excluding the records.

### Independent Validation

Great Expectations, Soda Core, and PySpark provide separate implementations for comparing failure counts and identifying rule discrepancies.

### Governance as Code

Governance metadata is maintained in version-controlled files and used to generate table and column metadata in Unity Catalog.

---

## 12. Limitations and Future Enhancements

Current limitations:

- Great Expectations operates on a pandas representation of the staged data.
- Soda Core operates on a DuckDB representation of the staged data.
- The in-memory validation approach is appropriate for this demonstration dataset but is not designed as a direct solution for very large production-scale datasets.
- The project does not currently implement scheduled pipeline execution.
- No email or chat notification service is configured.
- Thresholds are based on profiling and have not been calibrated using multiple historical runs.
- Owner and steward roles are illustrative.
- Governance metadata tags do not themselves grant access permissions.
- The project uses Unity Catalog for its demonstrative governance metadata rather than enterprise governance platforms such as Collibra or Microsoft Purview.

Potential future enhancements:

- Configure scheduled Databricks Jobs.
- Add run-over-run data quality trend tracking.
- Add run-over-run trend dashboards using the retained historical scorecards.
- Build a quarantine review and remediation workflow.
- Configure email or chat notifications.
- Add automated governance metadata verification.
- Implement threshold tuning and anomaly detection.
- Expand validation coverage to additional data quality dimensions.

---
