"""Builds notebooks/04_semantic_model.ipynb — creates the Direct Lake semantic model
over lh_gold with relationships, a date table and DAX measures (model-as-code)."""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "notebooks", "04_semantic_model.ipynb")


def cell(kind, src):
    src = src.strip("\n")
    c = {"cell_type": kind, "metadata": {}, "source": src.splitlines(keepends=True)}
    if kind == "code":
        c.update(outputs=[], execution_count=None)
    return c


cells = [
    cell("markdown", """# 04 · Semantic model — Direct Lake, as code
Builds the **Meridian Retail Model** on top of `lh_gold` using
[semantic-link-labs](https://github.com/microsoft/semantic-link-labs):

* Direct Lake tables (no import/refresh copies — Power BI reads the Delta tables in OneLake)
* star-schema relationships, `dim_date` marked as the date table
* DAX measures: sales, profit, margin, AOV, YoY growth, vs target, return rate
* technical key columns hidden from report authors

**Default lakehouse:** attach `lh_gold`."""),
    cell("code", "%pip install -q semantic-link-labs"),
    cell("code", """import sempy_labs as labs
from sempy_labs.tom import connect_semantic_model

MODEL = "Meridian Retail Model"
LAKEHOUSE = "lh_gold"
TABLES = ["dim_date", "dim_customer", "dim_product", "dim_store",
          "fact_sales", "fact_returns", "fact_sales_target"]

labs.directlake.generate_direct_lake_semantic_model(
    dataset=MODEL, tables=TABLES, source=LAKEHOUSE, source_type="Lakehouse",
    overwrite=True, refresh=False)
print("created", MODEL)"""),
    cell("markdown", "## Relationships, date table, measures"),
    cell("code", """RELATIONSHIPS = [  # (fact table, fact column, dimension table, dimension column)
    ("fact_sales", "date_key", "dim_date", "date_key"),
    ("fact_sales", "customer_id", "dim_customer", "customer_id"),
    ("fact_sales", "product_id", "dim_product", "product_id"),
    ("fact_sales", "store_id", "dim_store", "store_id"),
    ("fact_returns", "date_key", "dim_date", "date_key"),
    ("fact_returns", "customer_id", "dim_customer", "customer_id"),
    ("fact_returns", "product_id", "dim_product", "product_id"),
    ("fact_returns", "store_id", "dim_store", "store_id"),
    ("fact_sales_target", "date_key", "dim_date", "date_key"),
    ("fact_sales_target", "store_id", "dim_store", "store_id"),
]

MEASURES = {  # table: [(name, DAX, format, folder)]
    "fact_sales": [
        ("Net Sales", "SUM ( fact_sales[net_sales] )", "#,0", "Sales"),
        ("Gross Sales", "SUM ( fact_sales[gross_sales] )", "#,0", "Sales"),
        ("Discount Amount", "SUM ( fact_sales[discount_amount] )", "#,0", "Sales"),
        ("Discount %", "DIVIDE ( [Discount Amount], [Gross Sales] )", "0.0%", "Sales"),
        ("Units Sold", "SUM ( fact_sales[quantity] )", "#,0", "Sales"),
        ("Orders", "DISTINCTCOUNT ( fact_sales[order_id] )", "#,0", "Sales"),
        ("Customers", "DISTINCTCOUNT ( fact_sales[customer_id] )", "#,0", "Sales"),
        ("Avg Order Value", "DIVIDE ( [Net Sales], [Orders] )", "#,0.00", "Sales"),
        ("Gross Profit", "SUM ( fact_sales[gross_profit] )", "#,0", "Profit"),
        ("Gross Margin %", "DIVIDE ( [Gross Profit], [Net Sales] )", "0.0%", "Profit"),
        ("Net Sales PY", "CALCULATE ( [Net Sales], SAMEPERIODLASTYEAR ( dim_date[date] ) )", "#,0", "Time intelligence"),
        # one year in context: normal YoY; several years (e.g. a card over 2023-2025): latest year vs the year before
        ("YoY Growth %", "IF ( DISTINCTCOUNT ( dim_date[year] ) > 1, VAR y = MAX ( dim_date[year] ) VAR cur = CALCULATE ( [Net Sales], dim_date[year] = y ) VAR prev = CALCULATE ( [Net Sales], dim_date[year] = y - 1 ) RETURN DIVIDE ( cur - prev, prev ), IF ( NOT ISBLANK ( [Net Sales] ), DIVIDE ( [Net Sales] - [Net Sales PY], [Net Sales PY] ) ) )", "0.0%", "Time intelligence"),
        ("Net Sales YTD", "TOTALYTD ( [Net Sales], dim_date[date] )", "#,0", "Time intelligence"),
    ],
    "fact_sales_target": [
        ("Sales Target", "SUM ( fact_sales_target[target_amount] )", "#,0", "Targets"),
        ("Target Variance", "[Net Sales] - [Sales Target]", "#,0", "Targets"),
        ("Target Attainment %", "DIVIDE ( [Net Sales], [Sales Target] )", "0.0%", "Targets"),
        ('Attainment Colour', 'VAR a = [Target Attainment %] RETURN SWITCH ( TRUE (), ISBLANK ( a ), BLANK (), a >= 0.97, "#2E8B57", a >= 0.85, "#E3A008", "#D64545" )', None, "Targets"),
    ],
    "fact_returns": [
        ("Refund Amount", "SUM ( fact_returns[refund_amount] )", "#,0", "Returns"),
        ("Units Returned", "SUM ( fact_returns[quantity_returned] )", "#,0", "Returns"),
        ("Return Rate %", "DIVIDE ( [Refund Amount], [Net Sales] )", "0.0%", "Returns"),
        ('Defective Refunds', 'CALCULATE ( [Refund Amount], fact_returns[return_reason] = "Defective" )', "#,0", "Returns"),
    ],
}

HIDDEN = {  # technical columns report users should not drag around
    "fact_sales": ["date_key", "customer_id", "product_id", "store_id", "order_date", "line_number"],
    "fact_returns": ["date_key", "customer_id", "product_id", "store_id", "order_id", "return_id"],
    "fact_sales_target": ["date_key", "store_id", "month_start"],
    "dim_date": ["date_key"],
}

with connect_semantic_model(dataset=MODEL, readonly=False) as tom:
    for f_t, f_c, d_t, d_c in RELATIONSHIPS:
        tom.add_relationship(from_table=f_t, from_column=f_c, to_table=d_t, to_column=d_c,
                             from_cardinality="Many", to_cardinality="One")
    tom.mark_as_date_table(table_name="dim_date", column_name="date")
    for table, items in MEASURES.items():
        for name, dax, fmt, folder in items:
            tom.add_measure(table_name=table, measure_name=name, expression=dax,
                            format_string=fmt, display_folder=folder)
    for table, cols in HIDDEN.items():
        for c in cols:
            tom.model.Tables[table].Columns[c].IsHidden = True
    # month names sort by month number, not alphabetically
    tom.model.Tables["dim_date"].Columns["month_name"].SortByColumn = tom.model.Tables["dim_date"].Columns["month_num"]
print("relationships, measures and formatting applied")"""),
    cell("code", """labs.refresh_semantic_model(dataset=MODEL)
print("refreshed")"""),
    cell("markdown", "## Test the measures with DAX"),
    cell("code", """import sempy.fabric as fabric
display(fabric.evaluate_dax(MODEL, \"\"\"
EVALUATE
SUMMARIZECOLUMNS (
    dim_date[year],
    "Net Sales", [Net Sales],
    "Gross Margin %", [Gross Margin %],
    "YoY Growth %", [YoY Growth %],
    "Target Attainment %", [Target Attainment %],
    "Return Rate %", [Return Rate %]
)
ORDER BY dim_date[year]
\"\"\"))"""),
]

nb = {"cells": cells, "metadata": {"language_info": {"name": "python"},
      "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"}},
      "nbformat": 4, "nbformat_minor": 5}
with open(OUT, "w") as f:
    json.dump(nb, f, indent=1)
print("wrote", OUT)
