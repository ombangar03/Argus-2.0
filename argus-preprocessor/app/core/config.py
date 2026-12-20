
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    REDIS_HOST: str = "localhost"
    REDIS_PORT: int = 6379
    REDIS_DB: int = 0
    REDIS_PASSWORD: str | None = None

    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
    )

    PREPROCESSOR_STREAM: str = "queue:preprocessor:documents"
    PREPROCESSOR_GROUP: str = "preprocessor-workers"
    PREPROCESSOR_RESULT_STREAM: str = "preprocessor:documents:results"
    
settings = Settings()