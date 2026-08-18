from airflow.sdk import dag, task
import pendulum


@dag(
    start_date=pendulum.datetime(2026, 8, 18, tz="America/Chicago"),
    schedule=None,
    catchup=False,
    template_searchpath=["include"],
    tags=["tutorial"],
)
def second_dag():

    @task()
    def extract():
        return {"widget_a": 3012.25, "widget_b": 433.20}

    @task()
    def transform(sales: dict):
        return round(sum(sales.values()), 2)

    @task()
    def load(total: float):
        print(f"Total Sales: ${total}")

    load(transform(extract()))


second_dag()