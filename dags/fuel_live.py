"""Collection of the latest price of each station every 10 minutes (freshness).

The schedule follows the publication rhythm of the source, which rewrites the live feed
about every 10 minutes. The feed only shows the current price, so a station changing its
price twice between two runs is partly missed; the daily reconciliation DAG fills those
gaps from the yearly file.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="fuel_live",
    schedule="*/10 * * * *",  # matches the publication rhythm of the source
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,  # a missed run is not replayed: the daily reconciliation fills the gap
    max_active_runs=1,  # a slow run makes the next one wait: never two loads at once
    dagrun_timeout=timedelta(minutes=30),
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=15),
    },
    tags=["fuel-prices", "ingestion", "live"],
    doc_md=__doc__,
)
def fuel_live():
    @task
    def load_live_prices() -> dict:
        # Imported inside the task: the DAG file stays fast to parse.
        from dataclasses import asdict

        from fuel_ingestion.cli import run
        from fuel_ingestion.config import load_settings
        from fuel_ingestion.download import Source

        result = run(Source.INSTANTANE, load_settings())
        if result.declarations_read == 0:
            # An empty feed means a problem at the source, not "no price changed".
            raise ValueError("the live feed contained no price declaration")
        return asdict(result)  # shown in the UI (XCom): read and inserted counts

    load_live_prices()


fuel_live()
