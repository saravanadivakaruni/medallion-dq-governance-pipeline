# Databricks notebook source
# MAGIC %md
# MAGIC # 07 Governance in Unity Catalog
# MAGIC 1. Preflight: confirm the Gold tables match the independent pandas check.
# MAGIC 2. Add descriptions and tags to every table, driven by your governance files (ownership, classification, critical data elements).
# MAGIC 3. Read the metadata back, and look at lineage and history.
# MAGIC Required table/column descriptions and tags are applied and verified; unsupported optional Delta constraints and lineage features are reported without blocking the run.

# COMMAND ----------
import re
import pandas as pd
from pyspark.sql import functions as F

SCHEMA = "workspace.dq_pipeline"
VOLUME = "/Volumes/workspace/dq_pipeline/raw_files"
C = F.col

# The numbers your own pandas script printed (scripts/check_gold_total.py)
EXPECTED = {"total_units": 5557495, "revenue": 10240921, "products": 3791, "months": 13,
            "raw_rows": 541909, "exact_duplicates_removed": 5268, "staged_rows": 536641,
            "quarantined_rows": 3015, "clean_rows": 533626}

# COMMAND ----------
# PREFLIGHT
problems = []

def report(label, ok, detail=""):
    print(("PASS  " if ok else "FAIL  ") + label + ("" if ok or not detail else f"  -> {detail}"))
    if not ok:
        problems.append(label)

gold_tables = ["gold_sales_monthly_by_country", "gold_top_products", "gold_dq_scorecard",
               "gold_dq_dimension_summary", "gold_run_summary"]
for t in ["bronze_retail", "silver_staged", "silver_retail", "quarantine_retail", "ref_country", "dq_rules",
          "dq_check_results", "dq_engine_comparison", "pipeline_run_log"] + gold_tables:
    report(f"table {t} exists", spark.catalog.tableExists(f"{SCHEMA}.{t}"))

for f in ["data_ownership_matrix.csv", "data_classification.csv", "critical_data_elements.csv"]:
    import os
    report(f"{f} is in the volume", os.path.exists(f"{VOLUME}/{f}"), "upload it to the raw_files volume")
if problems:
    raise Exception(f"Preflight failed: {problems}")

sales = spark.table(f"{SCHEMA}.gold_sales_monthly_by_country").agg(
    F.sum("units").alias("u"), F.round(F.sum("revenue"), 0).alias("r"),
    F.countDistinct("month").alias("m")).first()
n_products = spark.table(f"{SCHEMA}.gold_top_products").count()
report(f"total units {sales['u']:,} equals the pandas check", sales["u"] == EXPECTED["total_units"], f"pandas says {EXPECTED['total_units']:,}")
report(f"revenue {sales['r']:,.0f} within 5 pounds of the pandas check",
       abs(sales["r"] - EXPECTED["revenue"]) <= 5, f"pandas says {EXPECTED['revenue']:,}")
report(f"products {n_products:,} equals the pandas check", n_products == EXPECTED["products"], f"pandas says {EXPECTED['products']:,}")
report(f"months {sales['m']} equals the pandas check", sales["m"] == EXPECTED["months"])

run_id = spark.table(f"{SCHEMA}.silver_retail").select("_run_id").first()[0]
summary = spark.table(f"{SCHEMA}.gold_run_summary").filter(C("run_id") == run_id).first()
report(f"gold_run_summary contains exactly one row for run {run_id}", summary is not None,
       "run notebook 06_gold.py successfully before governance")
if summary is None:
    raise Exception(f"Gold run summary is missing for run {run_id}; fix and rerun 06_gold.py before governance")
for key in ["raw_rows", "exact_duplicates_removed", "staged_rows", "quarantined_rows", "clean_rows"]:
    report(f"run summary {key} = {summary[key]:,}", summary[key] == EXPECTED[key], f"pandas says {EXPECTED[key]:,}")

sc = spark.table(f"{SCHEMA}.gold_dq_scorecard").filter(C("run_id") == run_id)
report(f"scorecard has {sc.count()} rows for this run (need 11)", sc.count() == 11)
report("no rule has status FAIL", sc.filter(C("status") == "FAIL").count() == 0)
if problems:
    raise Exception(f"Preflight failed, fix these first: {problems}")
print("\nPreflight passed: Databricks and the independent pandas check agree. run_id:", run_id)

# COMMAND ----------
# Helpers
def q(text):
    """Make text safe inside single quotes in SQL."""
    return str(text).replace("'", "''")

def snake(text):
    """'Head of Sales Operations' -> 'head_of_sales_operations' (safe as a tag value)."""
    return re.sub(r"[^a-z0-9]+", "_", str(text).lower()).strip("_")

results = {"ok": 0, "failed": 0, "required_failed": [], "optional_failed": []}

def run(sql, required=True):
    try:
        spark.sql(sql)
        results["ok"] += 1
    except Exception as e:
        results["failed"] += 1
        failure = {"sql": sql[:160], "error": str(e)[:300]}
        (results["required_failed"] if required else results["optional_failed"]).append(failure)
        level = "REQUIRED FAILURE" if required else "OPTIONAL WARNING"
        print(level, sql[:120], "->", str(e)[:150])

# COMMAND ----------
# Tables: description and tags. Owner, steward, custodian and domain come from your ownership matrix.
DESCRIPTIONS = {
    "bronze_retail": "Raw UCI Online Retail transactions exactly as received (all columns as text) plus audit columns.",
    "silver_staged": "Deduplicated, standardized and typed transactions before data quality validation, with validation flag columns.",
    "silver_retail": "Validated transactions: rows that passed every critical data quality rule.",
    "quarantine_retail": "Rows that broke at least one critical data quality rule, with the reasons in fail_reasons.",
    "gold_sales_monthly_by_country": "Monthly revenue, orders and units per country, sales lines only.",
    "gold_top_products": "Product performance by stock code: revenue, units and orders for every valid product code; no top-N limit is applied.",
    "gold_dq_scorecard": "Data quality scorecard: pass rate and status for every rule in every run.",
    "gold_dq_dimension_summary": "Scorecard rolled up by data quality dimension.",
    "gold_run_summary": "One row per pipeline run with row counts for raw, duplicate, quarantined and clean data.",
    "ref_country": "Approved list of valid country names used by the reference data check.",
    "dq_rules": "Rule registry: name, dimension, severity and threshold of every data quality rule.",
    "dq_check_results": "Raw results from each data quality engine: rows checked and rows failed per rule.",
    "dq_engine_comparison": "Failure counts from Great Expectations, Soda and PySpark side by side for each rule.",
    "pipeline_run_log": "Row counts from the Silver cleaning step for each run.",
}

def layer_of(table):
    for prefix in ["bronze", "silver", "quarantine", "gold"]:
        if table.startswith(prefix):
            return prefix
    return "reference" if table == "ref_country" else "control"

ownership = pd.read_csv(f"{VOLUME}/data_ownership_matrix.csv")
table_tags = {}
for _, row in ownership.iterrows():
    for table in [t.strip() for t in row["dataset"].split(";")]:
        table_tags[table] = {
            "layer": layer_of(table),
            "data_domain": snake(row["data_domain"]),
            "data_owner_role": snake(row["data_owner_role"]),
            "data_steward_role": snake(row["data_steward_role"]),
            "data_custodian_role": snake(row["data_custodian_role"]),
        }

missing = sorted(set(DESCRIPTIONS) - set(table_tags))
extra = sorted(set(table_tags) - set(DESCRIPTIONS))
assert not missing and not extra, f"ownership matrix and notebook disagree. Missing in matrix: {missing}. Unknown in notebook: {extra}"

for table, tags in table_tags.items():
    run(f"COMMENT ON TABLE {SCHEMA}.{table} IS '{q(DESCRIPTIONS[table])}'")
    tag_sql = ", ".join(f"'{k}' = '{q(v)}'" for k, v in tags.items())
    run(f"ALTER TABLE {SCHEMA}.{table} SET TAGS ({tag_sql})")
print(f"tables described and tagged: {len(table_tags)}  | so far ok={results['ok']} failed={results['failed']}")

# COMMAND ----------
# Columns: comment plus classification and critical-data-element tags, driven by your two governance files.
COLUMN_COMMENTS = {
    "InvoiceNo": "Invoice number; a C prefix marks a cancellation",
    "StockCode": "Product code, upper-cased; five digits plus up to two letters for products",
    "Description": "Product description, trimmed",
    "Quantity": "Units on the invoice line; negative for cancellations",
    "InvoiceDate": "Date and time of the invoice",
    "UnitPrice": "Price per unit; greater than zero for sales",
    "CustomerID": "Customer identifier; empty for guest checkouts; confidential",
    "Country": "Customer country, standardized to the approved reference list",
}
classification = dict(pd.read_csv(f"{VOLUME}/data_classification.csv")[["column", "classification"]].values)
cdes = set(pd.read_csv(f"{VOLUME}/critical_data_elements.csv")["cde"])
assert set(classification) == set(COLUMN_COMMENTS), "classification file and notebook list different columns"

for table in ["silver_staged", "silver_retail", "quarantine_retail"]:
    for col, comment in COLUMN_COMMENTS.items():
        run(f"ALTER TABLE {SCHEMA}.{table} ALTER COLUMN `{col}` COMMENT '{q(comment)}'")
        run(f"ALTER TABLE {SCHEMA}.{table} ALTER COLUMN `{col}` SET TAGS "
            f"('classification' = '{snake(classification[col])}', 'cde' = '{'true' if col in cdes else 'false'}')")
print(f"columns described and tagged on 3 tables  | so far ok={results['ok']} failed={results['failed']}")
 
# COMMAND ----------
# Verify required governance metadata was actually written, not merely attempted.
table_names_sql = ", ".join("'" + t + "'" for t in table_tags)
column_tables_sql = ", ".join("'" + t + "'" for t in ["silver_staged", "silver_retail", "quarantine_retail"])
n_table_tags = spark.sql(f"SELECT COUNT(*) FROM workspace.information_schema.table_tags WHERE schema_name = 'dq_pipeline' AND table_name IN ({table_names_sql})").first()[0]
n_column_tags = spark.sql(f"SELECT COUNT(*) FROM workspace.information_schema.column_tags WHERE schema_name = 'dq_pipeline' AND table_name IN ({column_tables_sql})").first()[0]
expected_table_tags = len(table_tags) * 5
expected_column_tags = 3 * len(COLUMN_COMMENTS) * 2
print(f"verified table tags: {n_table_tags} / {expected_table_tags} minimum expected")
print(f"verified column tags: {n_column_tags} / {expected_column_tags} minimum expected")
if n_table_tags < expected_table_tags:
    results["required_failed"].append({"sql": "table tag read-back", "error": f"found {n_table_tags}; expected at least {expected_table_tags}"})
if n_column_tags < expected_column_tags:
    results["required_failed"].append({"sql": "column tag read-back", "error": f"found {n_column_tags}; expected at least {expected_column_tags}"})
if results["required_failed"]:
    raise Exception(f"Required Unity Catalog metadata was not fully applied or verified: {results['required_failed']}")
if results["optional_failed"]:
    print(f"Optional features unavailable: {len(results['optional_failed'])}; see warnings above.")
else:
    print("All required governance descriptions and tags were applied and verified.")

# COMMAND ----------


# COMMAND ----------
# Read the governance metadata back from Unity Catalog
n_table_tags = spark.sql(f"SELECT COUNT(*) FROM workspace.information_schema.table_tags WHERE schema_name = 'dq_pipeline'").first()[0]
n_column_tags = spark.sql(f"SELECT COUNT(*) FROM workspace.information_schema.column_tags WHERE schema_name = 'dq_pipeline'").first()[0]
print(f"table tags: {n_table_tags} (expected {len(table_tags) * 5}) | column tags: {n_column_tags} (expected {3 * len(COLUMN_COMMENTS) * 2})")

display(spark.sql("""SELECT table_name, tag_name, tag_value FROM workspace.information_schema.table_tags
                     WHERE schema_name = 'dq_pipeline' AND table_name = 'silver_retail' ORDER BY tag_name"""))
display(spark.sql("""SELECT column_name, tag_name, tag_value FROM workspace.information_schema.column_tags
                     WHERE schema_name = 'dq_pipeline' AND table_name = 'silver_retail' ORDER BY column_name, tag_name"""))
display(spark.sql("""SELECT column_name, comment FROM workspace.information_schema.columns
                     WHERE table_schema = 'dq_pipeline' AND table_name = 'silver_retail' ORDER BY ordinal_position"""))
display(spark.sql("""SELECT table_name, comment FROM workspace.information_schema.tables
                     WHERE table_schema = 'dq_pipeline' ORDER BY table_name"""))

# COMMAND ----------
# Optional: enforce the rules inside the table itself (Delta constraints). silver_retail already satisfies both.
run(f"ALTER TABLE {SCHEMA}.silver_retail ALTER COLUMN InvoiceNo SET NOT NULL", required=False)
run(f"ALTER TABLE {SCHEMA}.silver_retail ADD CONSTRAINT unit_price_positive CHECK (UnitPrice > 0)", required=False)

# COMMAND ----------
# Audit trail and table facts (Delta keeps a history of every change)
display(spark.sql(f"DESCRIBE HISTORY {SCHEMA}.silver_retail").select("version", "timestamp", "operation"))
display(spark.sql(f"DESCRIBE DETAIL {SCHEMA}.silver_retail"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lineage (do this in the Databricks screen and take a screenshot for the README)
# MAGIC Catalog > workspace > dq_pipeline > `gold_sales_monthly_by_country` > **Lineage** tab > **See lineage graph**.
# MAGIC Lineage is recorded automatically when notebooks run, so it appears for the notebooks you already ran (it can take a few minutes).
# MAGIC Also open `silver_retail`, click a column such as `CustomerID`, and look at its tags and description.

# COMMAND ----------
# Optional: lineage as data (the system table may not be enabled on Free Edition; the try/except handles that)
try:
    display(spark.sql("""SELECT source_table_full_name, target_table_full_name, event_time
                         FROM system.access.table_lineage
                         WHERE target_table_full_name LIKE 'workspace.dq_pipeline.%'
                         ORDER BY event_time DESC LIMIT 50"""))
except Exception as e:
    print("Lineage system table is not available here:", str(e)[:160])

print(f"\nDONE. Statements ok={results['ok']} failed={results['failed']}")
print(f"Required metadata failures: {len(results['required_failed'])}; optional feature warnings: {len(results['optional_failed'])}")
