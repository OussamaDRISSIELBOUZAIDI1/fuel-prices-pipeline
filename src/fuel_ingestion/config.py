"""Runtime settings, read from environment variables.

In development they come from the local .env file; in Airflow they are set on the container.
Real environment variables always win over the .env file.
"""

import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv


@dataclass(frozen=True, slots=True)
class Settings:
    warehouse_host: str
    warehouse_port: int
    warehouse_db: str
    warehouse_user: str
    warehouse_password: str = field(repr=False)  # never printed in logs or error messages
    data_dir: Path = Path("data")
    landing_retention_days: int = 7
    http_timeout_seconds: int = 300

    def connection_kwargs(self) -> dict[str, str | int]:
        return {
            "host": self.warehouse_host,
            "port": self.warehouse_port,
            "dbname": self.warehouse_db,
            "user": self.warehouse_user,
            "password": self.warehouse_password,
            "connect_timeout": 10,
        }


def load_settings(*, use_dotenv: bool = True) -> Settings:
    if use_dotenv:
        load_dotenv()  # does not override variables that are already set
    password = os.getenv("WAREHOUSE_PASSWORD")
    if not password:
        raise RuntimeError("WAREHOUSE_PASSWORD is not set: copy .env.example to .env and fill it in.")
    return Settings(
        # 127.0.0.1 rather than "localhost": the port is published on IPv4 only.
        warehouse_host=os.getenv("WAREHOUSE_HOST", "127.0.0.1"),
        # Inside Docker the warehouse listens on 5432; from the host it is POSTGRES_HOST_PORT.
        warehouse_port=int(os.getenv("WAREHOUSE_PORT") or os.getenv("POSTGRES_HOST_PORT") or 5432),
        warehouse_db=os.getenv("WAREHOUSE_DB", "fuel_dw"),
        warehouse_user=os.getenv("WAREHOUSE_USER", "fuel"),
        warehouse_password=password,
        data_dir=Path(os.getenv("FUEL_DATA_DIR", "data")),
        landing_retention_days=int(os.getenv("LANDING_RETENTION_DAYS", "7")),
    )
