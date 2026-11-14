"""centralized settings for backend"""

import logging
import os
from enum import IntEnum
from functools import lru_cache
from typing import Annotated, Literal, Any

import sys

from pathlib import Path
from pydantic import Field
from pydantic_settings import SettingsConfigDict, BaseSettings



# Core backend config
class Settings(BaseSettings):
    # application
    env: str = "local"
    app_name: str = "impact-tracer"
    app_version: str = Field("n/a", alias="APP_VERSION")
    host: str = Field("0.0.0.0", alias="HOST")
    port: int = Field("8080", alias="PORT")

    model_config = SettingsConfigDict(case_sensitive=False, env_file=".env", extra="ignore")

    # application root path
    @property
    def root_path(self) -> Path:
        return Path(__file__).parents[2]

    @property
    def db_path(self) -> Path:
        return self.root_path / "backend" / "db" / "supply_chain.db"

    @property
    def log_dir(self) -> Path:
        return self.root_path  / "logs"

    @property
    def state_dir(self) -> Path:
        return self.root_path / "backend" / "cdc_state"

    @property
    def log4j_config(self) -> Path:
        return self.root_path / "backend" / "config" / "log4j2.properties"

    @property
    def debezium_properties(self):
        return {
        "name": "sqlite-connector",
        "connector.class": "io.debezium.connector.sqlite.SQLiteSourceConnector",
        "topic.prefix": "sqlite",
        "database.file.path": str(self.db_path),
        "table.include.list": "orders,customers",
        "snapshot.mode": "initial",
        "offset.storage": "org.apache.kafka.connect.storage.FileOffsetBackingStore",
        "offset.storage.file.filename": str(self.state_dir / "warehouse.offsets"),
        "offset.flush.interval.ms": "1000",
    }

    def assert_required_startup_variables(self) -> None:

        missing: list[str] = []

        def _require(vars_ : list[str]) -> None:
            for var in vars_:
                var = os.getenv(var)
                if not var or not str(var).strip():
                    missing.append(var)

        if missing:
            raise RuntimeError(f"Missing required variables for startup: {".".join(sorted(set(missing)))}")

@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings() #type: ignore[arg-typ]

settings = get_settings()



















