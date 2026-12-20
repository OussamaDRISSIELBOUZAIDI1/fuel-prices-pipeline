from pathlib import Path

import pytest

from fuel_ingestion.config import load_settings

ENV_VARS = (
    "WAREHOUSE_HOST",
    "WAREHOUSE_PORT",
    "POSTGRES_HOST_PORT",
    "WAREHOUSE_DB",
    "WAREHOUSE_USER",
    "WAREHOUSE_PASSWORD",
    "FUEL_DATA_DIR",
    "LANDING_RETENTION_DAYS",
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ENV_VARS:
        monkeypatch.delenv(name, raising=False)


def test_reads_settings_from_the_environment(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_HOST", "warehouse")
    monkeypatch.setenv("WAREHOUSE_PORT", "5432")
    monkeypatch.setenv("WAREHOUSE_PASSWORD", "s3cret")
    monkeypatch.setenv("FUEL_DATA_DIR", "/opt/data")

    settings = load_settings(use_dotenv=False)

    assert (settings.warehouse_host, settings.warehouse_port) == ("warehouse", 5432)
    assert settings.data_dir == Path("/opt/data")


def test_defaults_target_the_local_warehouse(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_PASSWORD", "s3cret")
    monkeypatch.setenv("POSTGRES_HOST_PORT", "5433")

    settings = load_settings(use_dotenv=False)

    assert (settings.warehouse_host, settings.warehouse_port) == ("127.0.0.1", 5433)
    assert (settings.warehouse_db, settings.warehouse_user) == ("fuel_dw", "fuel")
    assert settings.landing_retention_days == 7


def test_password_is_never_shown(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_PASSWORD", "s3cret")
    assert "s3cret" not in repr(load_settings(use_dotenv=False))


def test_missing_password_gives_a_clear_error():
    with pytest.raises(RuntimeError, match="WAREHOUSE_PASSWORD"):
        load_settings(use_dotenv=False)
