"""
sales_utils.py
---------------
Reusable business logic for the daily sales pipeline, kept separate from
the DAG (orchestration) code. This file has no Airflow imports at all --
that's intentional. Keeping "what the pipeline does" separate from "how
Airflow schedules and runs it" is a common pattern once projects grow past
a single toy DAG file, and it also means you could unit-test these
functions with plain pytest, no Airflow environment required.

Save this file at: include/sales_utils.py
"""

import random


def generate_sales_data(num_orders: int = 20) -> list[dict]:
    """Simulate pulling raw order data from a source system."""
    products = ["Widget A", "Widget B", "Widget C", "Widget D"]
    orders = []
    for i in range(num_orders):
        orders.append({
            "order_id": f"ORD-{1000 + i}",
            "product": random.choice(products),
            "quantity": random.randint(1, 5),
            "unit_price": round(random.uniform(5.0, 75.0), 2),
        })
    return orders


def clean_orders(orders: list[dict]) -> list[dict]:
    """Drop any order missing required fields or with invalid values."""
    cleaned = []
    for order in orders:
        if not order.get("order_id") or not order.get("product"):
            continue
        if order.get("quantity", 0) <= 0 or order.get("unit_price", 0) <= 0:
            continue
        cleaned.append(order)
    return cleaned


def calculate_metrics(orders: list[dict]) -> dict:
    """Roll cleaned orders up into summary stats."""
    total_revenue = sum(o["quantity"] * o["unit_price"] for o in orders)
    order_count = len(orders)
    average_order_value = round(total_revenue / order_count, 2) if order_count else 0.0
    return {
        "order_count": order_count,
        "total_revenue": round(total_revenue, 2),
        "average_order_value": average_order_value,
    }


def format_report(metrics: dict) -> str:
    """Turn a metrics dict into a human-readable report string."""
    return (
        "DAILY SALES REPORT\n"
        "-------------------\n"
        f"Orders processed: {metrics['order_count']}\n"
        f"Total revenue:    ${metrics['total_revenue']}\n"
        f"Avg order value:  ${metrics['average_order_value']}\n"
    )