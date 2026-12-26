"""Daily reconciliation from the yearly file (completeness).

The live feed misses the prices a station sets between two runs, and every run skipped
while the machine was off. Each morning this DAG reloads the yearly file from the last
successful yearly load (minus one day of margin), so any gap is filled however long it
lasted. Already known declarations are ignored, so overlaps are harmless.

New Year: the yearly file only holds the current year, so the end of last year can only come
from the archive file (published around 5 January). Until it is loaded with
`fuel-ingest archive --year <last year>`, this DAG fails in red without moving the bookmark.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="fuel_daily",
    # The source publishes the previous day around 00:45; 06:15 leaves a wide safety margin.
    schedule="15 6 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,  # no need to replay missed days: the resume window already covers them
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=15),  # leaves time for a late or flaky publication
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["fuel-prices", "ingestion", "daily"],
    doc_md=__doc__,
)
def fuel_daily():
    @task
    def load_yearly_changes() -> dict:
        from dataclasses import asdict

        from airflow.sdk.exceptions import AirflowFailException

        from fuel_ingestion.cli import MissingArchiveError, run
        from fuel_ingestion.config import load_settings
        from fuel_ingestion.download import Source

        try:
            result = run(Source.ANNEE, load_settings(), resume=True)
        except MissingArchiveError as error:
            # Retrying cannot help: someone must load last year's archive first. Fail now, in red.
            raise AirflowFailException(str(error)) from error
        if result.declarations_read == 0:
            # Thousands of declarations are made every day: none means a problem at the source.
            raise ValueError("the yearly file contained no declaration for the resume window")
        return asdict(result)

    load_yearly_changes()


fuel_daily()
