"""Independent check of the pipeline: rebuild the key numbers from the original Excel file with pandas only.
Run from the project root:  python scripts/check_gold_total.py"""
import pandas as pd

df = pd.read_excel("data/Online Retail.xlsx", dtype={"InvoiceNo": str, "StockCode": str})
ref = set(pd.read_csv("governance/ref_country.csv")["country_name"])
print("rows in the Excel file:", len(df))

# Silver step 1: remove exact duplicates, then standardize
df = df.drop_duplicates()
print("rows after removing exact duplicates:", len(df))
df["StockCode"] = df["StockCode"].str.upper()
df["Country"] = df["Country"].replace({"EIRE": "Ireland", "USA": "United States", "RSA": "South Africa"})

# Critical rules (a row is KEPT only if it passes all of them)
is_cancel = df["InvoiceNo"].str.startswith("C")
quantity_ok = ((df["Quantity"] > 0) & ~is_cancel) | ((df["Quantity"] < 0) & is_cancel)
price_ok = df["UnitPrice"] > 0
country_ok = df["Country"].isin(ref)
date_ok = df["InvoiceDate"].between(pd.Timestamp("2010-12-01 00:00:00"), pd.Timestamp("2011-12-31 23:59:59"))
invoice_ok = df["InvoiceNo"].notna()
kept = df[quantity_ok & price_ok & country_ok & date_ok & invoice_ok]
print("rows kept after the critical rules:", len(kept))
print("rows quarantined:", len(df) - len(kept))

# Gold: sales lines only (no cancellations, product codes only)
sales = kept[~kept["InvoiceNo"].str.startswith("C")]
sales = sales[sales["StockCode"].str.match(r"^[0-9]{5}[A-Z]{0,2}$")]
revenue = (sales["Quantity"] * sales["UnitPrice"]).round(2)
print("sales lines:", len(sales))
print("total units:", int(sales["Quantity"].sum()))
print("total revenue (nearest pound):", round(revenue.sum()))
print("distinct products:", sales["StockCode"].nunique())
print("months:", sales["InvoiceDate"].dt.to_period("M").nunique())