
from pathlib import Path
import pandas as pd

DATA_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"

orders = pd.read_csv(DATA_DIR / "olist_orders_dataset.csv")

print("\n===== DATASET SHAPE =====")
print(orders.shape)

print("\n===== DATA TYPES =====")
print(orders.dtypes)

print("\n===== MISSING VALUES =====")
print(orders.isnull().sum())

print("\n===== ORDER STATUS =====")
print(orders["order_status"].value_counts())

print("\n===== PRIMARY KEY VALIDATION =====")
print("Unique order IDs:", orders["order_id"].nunique())
print("Duplicate order IDs:", orders["order_id"].duplicated().sum())
print("Missing order IDs:", orders["order_id"].isnull().sum())

date_columns = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

for column in date_columns:
    orders[column] = pd.to_datetime(
        orders[column],
        errors="coerce"
    )

delivered = orders[
    (orders["order_status"] == "delivered")
    & orders["order_delivered_customer_date"].notna()
    & orders["order_estimated_delivery_date"].notna()
    & orders["order_purchase_timestamp"].notna()
].copy()

print("\n===== DELIVERED ORDERS =====")
print("Total orders:", len(orders))
print("Analyzable delivered orders:", len(delivered))

delivered["delivery_days"] = (
    delivered["order_delivered_customer_date"].dt.normalize()
    - delivered["order_purchase_timestamp"].dt.normalize()
).dt.days

delivered["estimated_days"] = (
    delivered["order_estimated_delivery_date"].dt.normalize()
    - delivered["order_purchase_timestamp"].dt.normalize()
).dt.days

delivered["delay_days"] = (
    delivered["delivery_days"]
    - delivered["estimated_days"]
)

delivered["is_late"] = (
    delivered["delay_days"] > 0
).astype(int)

total_delivered = len(delivered)
late_orders = delivered["is_late"].sum()
on_time_orders = total_delivered - late_orders

late_rate = delivered["is_late"].mean() * 100

print("\n===== LOGISTICS KPIs =====")

print("Delivered orders:", total_delivered)
print("Late orders:", late_orders)
print("On-time orders:", on_time_orders)

print("Late rate:", round(late_rate, 2), "%")

print(
    "Average delivery duration:",
    round(delivered["delivery_days"].mean(), 2),
    "days"
)

print(
    "Average delay for late orders:",
    round(
        delivered.loc[
            delivered["is_late"] == 1, "delay_days"
        ].mean(),
        2
    ),
    "days"
)

print("\n===== TARGET DISTRIBUTION =====")
print(delivered["is_late"].value_counts())

print("\n===== TARGET PERCENTAGE =====")
print(delivered["is_late"].value_counts(normalize=True) * 100)

print("\n===== DELIVERY STATISTICS =====")
print(
    delivered[
        ["delivery_days", "estimated_days", "delay_days"]
    ].describe()
)

customers = pd.read_csv(
    DATA_DIR / "olist_customers_dataset.csv"
)

delivered = delivered.merge(
    customers[
        ["customer_id", "customer_city", "customer_state"]
    ],
    on="customer_id",
    how="left",
    validate="many_to_one"
)

print("\n===== ORDERS WITH CUSTOMER LOCATION =====")

print(delivered[
    ["order_id", "customer_state", "delivery_days", "is_late"]
].head())

print(
    "Missing customer states:",
    delivered["customer_state"].isna().sum()
)

regional_kpis = delivered.groupby(
    "customer_state"
).agg(
    total_orders=("order_id", "count"),
    late_orders=("is_late", "sum"),
    avg_delivery_days=("delivery_days", "mean")
).reset_index()

regional_kpis["on_time_orders"] = (
    regional_kpis["total_orders"]
    - regional_kpis["late_orders"]
)

regional_kpis["late_rate"] = (
    regional_kpis["late_orders"]
    / regional_kpis["total_orders"]
) * 100

regional_kpis = regional_kpis.sort_values(
    "late_rate",
    ascending=False
)

print("\n===== REGIONAL LOGISTICS KPIs =====")

print(regional_kpis.round(2).to_string(index=False))

delivered["order_month"] = (
    delivered["order_purchase_timestamp"]
    .dt.to_period("M")
    .astype(str)
)

monthly_kpis = delivered.groupby(
    "order_month"
).agg(
    total_orders=("order_id", "count"),
    late_orders=("is_late", "sum"),
    avg_delivery_days=("delivery_days", "mean")
).reset_index()

monthly_kpis["late_rate"] = (
    monthly_kpis["late_orders"]
    / monthly_kpis["total_orders"]
) * 100

print("\n===== MONTHLY LOGISTICS KPIs =====")

print(monthly_kpis.round(2).to_string(index=False))