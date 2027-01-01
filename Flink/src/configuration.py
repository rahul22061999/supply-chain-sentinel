"""Global settings module."""

from __future__ import  annotations

from functools import lru_cache
from typing import Self
from zoneinfo import ZoneInfo

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    env: str = "local"
    app_name: str = "impact-tracer"
    app_version: str = Field("n/a", alias="APP_VERSION")
    host: str = Field("0.0.0.0", alias="HOST")
    port: int = Field(8081, alias="PORT")

    # database
    postgres_username: SecretStr = Field(alias="POSTGRES_USERNAME")
    postgres_password: SecretStr = Field(alias="POSTGRES_PASSWORD")
    postgres_host: str = Field(alias="POSTGRES_HOST")
    postgres_port: int = Field(alias="POSTGRES_PORT")
    postgres_database: str = Field(alias="POSTGRES_DATABASE")
    postgres_schema: str = Field(default="wms")

    # Flink CDC (slot name and startup position are set in cdc_source.py)
    debezium_publication_name: str = "wms_publication"

    # Kafka, for write_to_kafka in sink.py ("broker" is the compose service name)
    kafka_bootstrap_servers: str = Field("broker:9092", alias="KAFKA_BOOTSTRAP_SERVERS")

    # Times written to order_state / sla_exceptions are local to this zone,
    # formatted like the WMS dates: YYYY-MM-DD HH:MM:SS
    time_zone: str = Field("America/Los_Angeles", alias="TIME_ZONE")

    @field_validator("time_zone")
    @classmethod
    def assert_valid_time_zone(cls, value: str) -> str:
        ZoneInfo(value)  # raises for an unknown zone name
        return value

    @property
    def jdbc_url(self) -> str:
        # Used by the JDBC sinks in sink.py
        return (
            f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}"
            f"/{self.postgres_database}"
        )

    @property
    def cdc_tables(self) -> list[str]:
        return [
            "ord", "ord_line","pckwrk_dtl",
        ]

    @model_validator(mode="after")
    def assert_required_startup_variables(self) -> Self:

        missing: list[str] = []

        required = {
            "POSTGRES_USERNAME": self.postgres_username.get_secret_value(),
            "POSTGRES_PASSWORD": self.postgres_password.get_secret_value(),
            "POSTGRES_HOST": self.postgres_host,
            "POSTGRES_DATABASE": self.postgres_database,
        }

        for name, value in required.items():
            if not value or not value.strip():
                missing.append(name)

        if missing:
            raise ValueError(
                f"Empty startup variables: {', '.join(missing)}"
            )

        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings() #type: ignore[arg-typ]

settings = get_settings()