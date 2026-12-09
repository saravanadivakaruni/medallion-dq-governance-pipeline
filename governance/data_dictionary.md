# Data dictionary: silver_retail

| Column | Type | Description | Rule | Nullable | CDE | Classification |
|---|---|---|---|---|---|---|
| InvoiceNo | string | Invoice number; a C prefix marks a cancellation | Not null | No | Yes | Internal |
| StockCode | string | Stock code, upper-cased; may identify a product or a legitimate non-product charge (for example POST, DOT, or M) | Warning-level product-code pattern: five digits plus up to two letters; non-matching charge codes are retained | No | Yes | Internal |
| Description | string | Product description, trimmed | Free text | Yes | No | Internal |
| Quantity | int | Units on the line | Positive for sales, negative for cancellations | No | Yes | Internal |
| InvoiceDate | timestamp | Date and time of the invoice | 2010-12-01 to 2011-12-31 (data runs to 2011-12-09) | No | Yes | Internal |
| UnitPrice | double | Price per unit | Greater than 0 | No | Yes | Internal |
| CustomerID | string | Customer identifier | Empty for guest checkouts | Yes | Yes | Confidential |
| Country | string | Customer country | Must exist in ref_country (aliases EIRE, USA, RSA mapped) | No | No | Internal |
| _bronze_row_id | bigint | Row id from the Bronze table, for traceability | System generated | No | No | Internal |
| _run_id | string | Pipeline run that produced the row (yyyyMMddHHmmssSSS; 17 digits including milliseconds) | System generated | No | No | Internal |

## Runtime verification note (9 December 2026)

Databricks checks on the tested run found zero NULL StockCode values in both Silver staging (536,641 rows) and clean Silver (533,626 rows). The warning-level StockCode pattern check reported 2,989 non-matching rows in staging and 2,954 in clean Silver. These rows are not automatically defects: the rule documentation identifies non-product codes such as POST, DOT, and M as legitimate business-charge codes, and the rule is warning-level. The observed NULL counts apply to the tested dataset/run and do not guarantee that future inputs will contain no NULL values.
