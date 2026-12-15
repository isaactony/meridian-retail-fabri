# Fabric notebook source

# METADATA ********************

# META {
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "467967bb-09c3-4ecc-8e44-cd062397532c",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "770fb0e0-c8b3-485a-b29a-0811485772df",
# META       "known_lakehouses": [
# META         {
# META           "id": "467967bb-09c3-4ecc-8e44-cd062397532c"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 14 · Semantic model — relationships on surrogate keys (one-off)
# With SCD Type 2, `customer_id` and `product_id` are no longer unique in the dimensions, so the relationships move
# to `customer_key` and `product_key`. This adds the new columns to the Direct Lake tables, swaps the relationships
# and hides the keys.
# 
# **Default lakehouse:** attach `lh_gold`.

# CELL ********************

%pip install -q semantic-link-labs

# CELL ********************

import sempy_labs as labs
from sempy_labs.tom import connect_semantic_model

MODEL = "Meridian Retail Model"
NEW_COLUMNS = {
    "dim_customer": [("customer_key", "Int64"), ("valid_from", "DateTime"), ("valid_to", "DateTime"), ("is_current", "Boolean")],
    "dim_product":  [("product_key", "Int64"), ("valid_from", "DateTime"), ("valid_to", "DateTime"), ("is_current", "Boolean")],
    "fact_sales":   [("customer_key", "Int64"), ("product_key", "Int64")],
    "fact_returns": [("customer_key", "Int64"), ("product_key", "Int64")],
}

with connect_semantic_model(dataset=MODEL, readonly=False) as tom:
    for table, cols in NEW_COLUMNS.items():
        existing = {c.Name for c in tom.model.Tables[table].Columns}
        for name, dtype in cols:
            if name not in existing:
                tom.add_data_column(table_name=table, column_name=name, source_column=name, data_type=dtype)

    # drop the relationships on the business ids ...
    for r in list(tom.model.Relationships):
        if r.FromTable.Name in ("fact_sales", "fact_returns") and r.FromColumn.Name in ("customer_id", "product_id"):
            tom.model.Relationships.Remove(r)
    # ... and join on the surrogate keys instead
    for fact in ("fact_sales", "fact_returns"):
        for key, dim in (("customer_key", "dim_customer"), ("product_key", "dim_product")):
            tom.add_relationship(from_table=fact, from_column=key, to_table=dim, to_column=key,
                                 from_cardinality="Many", to_cardinality="One")
            tom.model.Tables[fact].Columns[key].IsHidden = True
    tom.model.Tables["dim_customer"].Columns["customer_key"].IsHidden = True
    tom.model.Tables["dim_product"].Columns["product_key"].IsHidden = True
print("relationships now use customer_key and product_key")

# CELL ********************

labs.refresh_semantic_model(dataset=MODEL)
print("refreshed")
