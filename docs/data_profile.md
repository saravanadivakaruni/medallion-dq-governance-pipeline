# Data profile: UCI Online Retail

Rows: 541,909 | Columns: 8 | Period: 2010-12-01 to 2011-12-09

## Findings
| # | Issue | Count | DQ dimension | Note |
|---|---|---|---|---|
| 1 | CustomerID missing | 135,080 (24.93%) | Completeness | Guest checkouts are legitimate, so a warning only |
| 2 | Description missing | 1,454 (0.27%) | Completeness | Warning |
| 3 | Exact duplicate rows | 5,268 | Uniqueness | Remove in Silver |
| 4 | Negative Quantity on a non-cancellation invoice | 1,336 | Consistency | Critical rule |
| 5 | UnitPrice <= 0 | 2,517 (2,515 zero + 2 negative) | Validity | Sample rows have no Description or CustomerID: looks like stock adjustments |
| 6 | Non-countries in Country | "Unspecified", "European Community" | Reference data | Fail the reference check |
| 7 | Country aliases | EIRE, USA, RSA | Consistency | Map to Ireland, United States, South Africa |
| 8 | Non-product stock codes | 2,995 rows (POST, DOT, M, C2, D, S, BANK CHARGES...) | Consistency | Warning |
| 9 | Lower-case letters in StockCode | 1,977 | Consistency | Upper-case in Silver |
| 10 | Same (InvoiceNo, StockCode), not exact duplicates | 10,615 rows | Uniqueness | Warning |
| 11 | Descriptions with leading/trailing spaces | 113,453 | Consistency | Trim in Silver (verify with examples) |
## Latest pipeline validation counts

The table above is a source-profile snapshot taken before Silver exact-duplicate removal. The latest successfully validated pipeline run (`20261209092618228`) evaluated 536,641 staged rows after removing 5,268 exact duplicates. Its reported rule-failure counts were:

| Rule | Failed rows after deduplication | Pass rate |
|---|---:|---:|
| values_parseable | 0 | 100.000% |
| invoice_no_not_null | 0 | 100.000% |
| unit_price_positive | 2,512 | 99.532% |
| invoice_date_in_range | 0 | 100.000% |
| quantity_sign_matches_invoice_type | 1,336 | 99.751% |
| country_in_reference | 503 | 99.906% |
| customer_id_not_null | 135,037 | 74.837% |
| description_not_null | 1,454 | 99.729% |
| stock_code_pattern | 2,989 | 99.443% |
| invoice_stock_key_unique | 10,619 | 98.021% |

These are rule-level failing-row counts, not mutually exclusive record counts: a row may fail more than one rule. They should not be directly compared with the source-profile snapshot without accounting for duplicate removal and standardisation.
