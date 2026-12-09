# Databricks notebook source
# MAGIC %md
# MAGIC # 06 Gold: business tables, data quality scorecard, alert
# MAGIC Gold is built only from `silver_retail` (rows that passed every critical rule).
# MAGIC Outputs: `gold_sales_monthly_by_country`, `gold_top_products`, `gold_dq_scorecard`,
# MAGIC `gold_dq_dimension_summary`, `gold_run_summary`. The last cells raise an error if a critical rule is below its threshold.

# COMMAND ----------
from pyspark.sql import functions as F

SCHEMA = "workspace.dq_pipeline"
C = F.col
STOCK_PATTERN = r"^[0-9]{5}[A-Z]{0,2}$"

for table in ["silver_retail", "quarantine_retail", "dq_check_results", "dq_engine_comparison", "pipeline_run_log"]:
    assert spark.catalog.tableExists(f"{SCHEMA}.{table}"), f"table {table} is missing: go back to the earlier steps"

silver = spark.table(f"{SCHEMA}.silver_retail")
run_id = silver.select("_run_id").first()[0]
print("run_id:", run_id)

# COMMAND ----------
# Gold table 1: sales by month and country. Sales lines only: no cancellations, no non-product codes (POST, DOT, ...)
sales = (silver
    .filter(~C("InvoiceNo").startswith("C"))
    .filter(C("StockCode").rlike(STOCK_PATTERN))
    .withColumn("line_revenue", F.round(C("Quantity") * C("UnitPrice"), 2))
    .withColumn("month", F.date_trunc("month", "InvoiceDate").cast("date")))

(sales.groupBy("month", "Country")
      .agg(F.round(F.sum("line_revenue"), 2).alias("revenue"),
           F.countDistinct("InvoiceNo").alias("orders"),
           F.sum("Quantity").alias("units"))
      .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{SCHEMA}.gold_sales_monthly_by_country"))

# Gold table 2: revenue by product. A product can have several spellings of its description,
# so we take the alphabetically first one to keep results repeatable.
(sales.groupBy("StockCode")
      .agg(F.min("Description").alias("description"),
           F.round(F.sum("line_revenue"), 2).alias("revenue"),
           F.sum("Quantity").alias("units"),
           F.countDistinct("InvoiceNo").alias("orders"))
      .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{SCHEMA}.gold_top_products"))

print("sales rows by month and country:", spark.table(f"{SCHEMA}.gold_sales_monthly_by_country").count())
print("products:", spark.table(f"{SCHEMA}.gold_top_products").count())

# COMMAND ----------
# Gold table 3: the scorecard. Great Expectations is the main engine; all_agree says whether all engines matched.
checks = (spark.table(f"{SCHEMA}.dq_check_results")
    .filter((C("engine") == "great_expectations") & (C("run_id") == run_id))
    .select("run_id", "run_ts", "dimension", "check_name", "severity",
            "records_checked", "records_failed", "threshold_pct"))

agree = spark.table(f"{SCHEMA}.dq_engine_comparison").select("run_id", "check_name", C("all_agree"))
checks = checks.join(agree, ["run_id", "check_name"], "left")

# The exact-duplicate removal from the Silver step is also a quality check (uniqueness)
dedupe = (spark.table(f"{SCHEMA}.pipeline_run_log")
    .filter(C("run_id") == run_id)
    .dropDuplicates(["run_id"]).select(
    "run_id", C("logged_ts").alias("run_ts"),
    F.lit("Uniqueness").alias("dimension"), F.lit("exact_duplicate_rows").alias("check_name"),
    F.lit("critical").alias("severity"),
    C("raw_rows").alias("records_checked"), C("exact_duplicates_removed").alias("records_failed"),
    F.lit(98.0).alias("threshold_pct"), F.lit(None).cast("boolean").alias("all_agree")))

scorecard = (checks.unionByName(dedupe)
    .withColumn("pass_rate_pct", F.round(100 * (C("records_checked") - C("records_failed")) / C("records_checked"), 3))
    .withColumn("status", F.when(C("pass_rate_pct") >= C("threshold_pct"), "PASS").otherwise("FAIL")))

# Preserve scorecards from previous runs while replacing this run if the notebook is re-run.
(scorecard.write.format("delta").mode("overwrite")
    .option("replaceWhere", f"run_id = '{run_id}'")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{SCHEMA}.gold_dq_scorecard"))

# One row per dimension, handy for a chart
dimension_summary = (spark.table(f"{SCHEMA}.gold_dq_scorecard")
    .filter(C("run_id") == run_id)
    .groupBy("run_id", "dimension")
    .agg(F.count("*").alias("rules"),
         F.sum(F.when(C("status") == "FAIL", 1).otherwise(0)).alias("failed_rules"),
         F.min("pass_rate_pct").alias("lowest_pass_rate_pct")))

# Keep historical dimension summaries and replace only the current run's rows.
(dimension_summary.write.format("delta").mode("overwrite")
    .option("replaceWhere", f"run_id = '{run_id}'")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{SCHEMA}.gold_dq_dimension_summary"))

latest = spark.table(f"{SCHEMA}.gold_dq_scorecard").filter(C("run_id") == run_id)
display(latest.orderBy("dimension", "check_name"))

# COMMAND ----------
# Gold table 4: one summary row per run (these are the numbers for your README and resume)
log_rows = spark.table(f"{SCHEMA}.pipeline_run_log").filter(C("run_id") == run_id).collect()
assert len(log_rows) == 1, f"expected exactly one pipeline_run_log row for {run_id}, found {len(log_rows)}"
log = log_rows[0]
n_quarantine = spark.table(f"{SCHEMA}.quarantine_retail").count()
n_clean = silver.count()
assert log.rows_after_dedupe == n_quarantine + n_clean, "staged rows must equal quarantined plus clean rows"

SUMMARY_TABLE = f"{SCHEMA}.gold_run_summary"
if spark.catalog.tableExists(SUMMARY_TABLE):
    spark.sql(f"DELETE FROM {SUMMARY_TABLE} WHERE run_id = '{run_id}'")
(spark.createDataFrame(
        [(run_id, log.raw_rows, log.exact_duplicates_removed, log.rows_after_dedupe, n_quarantine, n_clean,
          round(100 * n_quarantine / log.rows_after_dedupe, 3))],
        "run_id string, raw_rows long, exact_duplicates_removed long, staged_rows long, "
        "quarantined_rows long, clean_rows long, quarantine_pct double")
    .withColumn("summarised_ts", F.current_timestamp())
    .write.format("delta").mode("append").saveAsTable(SUMMARY_TABLE))
display(spark.table(SUMMARY_TABLE).filter(C("run_id") == run_id))

# COMMAND ----------
# THE ALERT. A critical rule below its threshold raises an error, which marks the run as failed.
def breaches(rows, overrides=None):
    overrides = overrides or {}
    found = []
    for r in rows:
        threshold = overrides.get(r.check_name, r.threshold_pct)
        if r.pass_rate_pct < threshold:
            found.append((r.severity, r.check_name, r.pass_rate_pct, threshold))
    return found

rows = latest.collect()
found = breaches(rows)

for severity, name, rate, threshold in found:
    if severity == "warning":
        print(f"WARNING: {name} pass rate {rate}% is below its threshold of {threshold}%")

critical_found = [b for b in found if b[0] == "critical"]
if critical_found:
    detail = "; ".join(f"{name} {rate}% < {threshold}%" for _, name, rate, threshold in critical_found)
    raise Exception(f"DATA QUALITY THRESHOLD BREACH (run {run_id}): {detail}")
print("All critical rules are within their thresholds.")

# COMMAND ----------
# DEMO (safe): shows what the alert WOULD do if unit_price_positive needed a 100% pass rate. Nothing is changed or raised.
demo = [b for b in breaches(rows, overrides={"unit_price_positive": 100.0}) if b[0] == "critical"]
for _, name, rate, threshold in demo:
    print(f"DEMO: the alert would fire: {name} {rate}% < {threshold}%")
print("Demo finished.")
