"""
daily_sales_report_dag
-----------------------
A five-task pipeline: extract -> clean -> summarize -> branch (alert vs.
report) -> write output. Business logic lives in include/sales_utils.py;
this file only handles orchestration (order, scheduling, branching).

Save this file at: dags/daily_sales_report_dag.py
(it imports include/sales_utils.py -- both files need to be in place)
"""

import pendulum
from airflow.sdk import dag, task
from include.sales_utils import (
    generate_sales_data,
    clean_orders,
    calculate_metrics,
    format_report,
)

REVENUE_ALERT_THRESHOLD = 500.00


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 8, 18, tz="America/Chicago"),
    catchup=False,
    tags=["tutorial", "sales"],
)
def daily_sales_report():

    @task()
    def extract():
        """Simulate pulling raw orders from a source system."""
        return generate_sales_data(num_orders=20)

    @task()
    def clean(raw_orders: list):
        """Drop invalid/incomplete records."""
        return clean_orders(raw_orders)

    @task()
    def summarize(orders: list):
        """Roll orders up into revenue/order-count metrics."""
        return calculate_metrics(orders)

    @task.branch()
    def check_revenue(metrics: dict):
        """Decide which path to take based on total revenue."""
        if metrics["total_revenue"] < REVENUE_ALERT_THRESHOLD:
            return "send_low_revenue_alert"
        return "generate_report"

    @task()
    def send_low_revenue_alert(metrics: dict):
        """Stand-in for a real alert (Slack/email) -- just logs for now."""
        print(
            f"ALERT: revenue ${metrics['total_revenue']} is below the "
            f"${REVENUE_ALERT_THRESHOLD} threshold."
        )

    @task()
    def generate_report(metrics: dict):
        """Stand-in for writing a real report file -- just logs for now."""
        print(format_report(metrics))

    raw_orders = extract()
    cleaned_orders = clean(raw_orders)
    metrics = summarize(cleaned_orders)

    branch = check_revenue(metrics)
    alert_task = send_low_revenue_alert(metrics)
    report_task = generate_report(metrics)

    branch >> [alert_task, report_task]


daily_sales_report()