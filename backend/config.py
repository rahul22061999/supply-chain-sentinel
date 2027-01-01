"""Centralized settings for the backend."""

from functools import lru_cache
from pathlib import Path

from pydantic import BaseModel, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


BACKEND_DIR = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = BACKEND_DIR / "persistent_agent"

# backend/.env, found from any working directory (a bare ".env" would be looked
# up in whatever folder Python was started from)
ENV_FILE = BACKEND_DIR / ".env"

class BaseConfig(BaseSettings):

    model_config = SettingsConfigDict(
        case_sensitive=False,
        env_file=ENV_FILE,
        env_file_encoding="utf-8",
        extra="ignore",
    )

class AppSettings(BaseConfig):

    env: str = "local"
    name: str = Field(default="impact-tracer", alias="APP_NAME")
    version: str = Field(default="n/a", alias="APP_VERSION")
    host: str = "0.0.0.0"
    port: int = 8080

    @property
    def root_path(self) -> Path:
        # project root: backend/config.py -> backend -> project root
        return BACKEND_DIR.parent

    @property
    def log_dir(self) -> Path:
        return self.root_path / "logs"


class RuntimeSettings(BaseConfig):

    classification_workers: int = Field(default=1, ge=1)
    thread_pool_size: int = Field(default=1, ge=1)


class OpenAISettings(BaseConfig):

    model_config = SettingsConfigDict(
        env_prefix="OPENAI_DECISIONS_"
    )

    model: str = "gpt-6-luna"
    api_key: SecretStr


class PostgresSettings(BaseConfig):

    model_config = SettingsConfigDict(
        env_prefix="POSTGRES_"
    )

    username: SecretStr
    password: SecretStr
    host: str
    port: int
    database: str

    schema_name: str = Field(
        default="wms",
        validation_alias="POSTGRES_SCHEMA"
    )

class KafkaSettings(BaseConfig):

    model_config = SettingsConfigDict(
        env_prefix="KAFKA_"
    )

    bootstrap_servers: str = "localhost:9094"
    security_protocol: str = "PLAINTEXT"
    client_id: str = "impact-tracer-backend"
    enabled: bool = True
    group_id: str = "impact-tracer-backend"
    auto_offset_reset: str = "earliest"

    consumer_topics: list[str] = Field(
        default_factory=lambda: [
            "picking-exceptions",
            "order-exceptions",
        ]
    )

class LLMSettings(BaseConfig):

    nvidia_api_key: SecretStr
    langsmith_api_key: SecretStr
    # local model served by Ollama
    model: str = "gemma4:12b"
    ollama_base_url: str = "http://localhost:11434"
    # tokens for prompt + answer. A run reaches about 16k, and Ollama silently drops
    # the start of anything longer than this (gemma4:12b supports up to 262144)
    num_ctx: int = 32768
    reasoning: bool = False     # the model's thinking mode: slower
    temperature: float = 1      # gemma4's own default; 0 makes it repeat the same query
    top_p: float = 0.95

class Settings(BaseModel):
    data_dir: Path = DEFAULT_DATA_DIR

    app: AppSettings = Field(
        default_factory=AppSettings
    )

    runtime: RuntimeSettings = Field(
        default_factory=RuntimeSettings
    )

    postgres: PostgresSettings = Field(
        default_factory=PostgresSettings
    )

    kafka: KafkaSettings = Field(
        default_factory=KafkaSettings
    )

    openai: OpenAISettings = Field(
        default_factory=OpenAISettings
    )

    llm: LLMSettings = Field(
        default_factory=LLMSettings
    )

@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()

settings = get_settings()