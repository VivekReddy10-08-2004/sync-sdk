from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    database_url: str = "sqlite+aiosqlite:///./sync_dev.db"
    sync_base_url: str = "http://127.0.0.1:8000"
    client_database: str = "./client-data/client.db"
    client_id: str = "reference-client"

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="SYNC_",
        extra="ignore",
    )


settings = Settings()