"""DAG integrity tests: every DAG file imports cleanly and follows the project's conventions.

Airflow does not run natively on Windows, so these tests are skipped when Airflow is not installed;
they run inside the Airflow image and in CI.
"""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAGS_FOLDER = Path(__file__).parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_FOLDER))


def test_dags_import_without_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags_are_defined(dagbag):
    assert {"fuel_live", "fuel_daily"} <= set(dagbag.dag_ids)


@pytest.mark.parametrize("dag_id", ["fuel_live", "fuel_daily"])
def test_dag_conventions(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.tags and "fuel-prices" in dag.tags
    for t in dag.tasks:
        assert t.retries >= 1, f"{t.task_id} has no retries"
        assert t.execution_timeout is not None, f"{t.task_id} has no timeout"


def test_live_dag_runs_every_10_minutes_in_paris_time(dagbag):
    timetable = dagbag.get_dag("fuel_live").timetable
    assert timetable.expression == "*/10 * * * *"
    assert str(timetable.timezone) == "Europe/Paris"


def test_daily_dag_runs_after_the_source_publication(dagbag):
    timetable = dagbag.get_dag("fuel_daily").timetable
    assert timetable.expression == "15 6 * * *"
    assert str(timetable.timezone) == "Europe/Paris"
