import os
from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict

# Resolve the project root directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

class Settings(BaseSettings):
    # Production DB — write-only, used only in upload worker
    PRODUCTION_DB_URL: str

    # Local staging SQLite path
    STAGING_DB_PATH: str = str(PROJECT_ROOT / "prayas_data" / "staging" / "prayas_staging.db")

    # Redis for Celery broker and backend
    REDIS_URL: str = "redis://localhost:6379/0"

    # data.gov.in free API key (register at data.gov.in)
    DATA_GOV_IN_API_KEY: str = ""

    # routing.run key (for plain language generation — optional, can be added later)
    ROUTING_RUN_API_KEY: str = ""
    LLM_MODEL: str = "claude-opus-4-8"

    # Local file storage
    RAW_DATA_DIR: str = str(PROJECT_ROOT / "prayas_data" / "raw")
    LOG_DIR: str = str(PROJECT_ROOT / "prayas_data" / "logs")

    # Scraping behavior — respectful defaults
    MIN_DELAY_BETWEEN_REQUESTS: float = 1.0     # seconds, same domain
    REQUEST_TIMEOUT_SECONDS: int = 120
    MAX_RETRIES: int = 3

    # Verification thresholds
    MAX_DUPE_RATE_BEFORE_REVIEW: float = 0.30
    UPLOAD_CHUNK_SIZE: int = 5_000

    # Notifications — set these to get alerts on failures
    ALERT_EMAIL: str = ""
    ALERT_WEBHOOK: str = ""         # Discord webhook or similar

    model_config = SettingsConfigDict(
        env_file=str(PROJECT_ROOT / ".env"),
        env_file_encoding='utf-8',
        extra='ignore'
    )

# Instantiate settings
settings = Settings()

# Ensure directories exist
os.makedirs(settings.RAW_DATA_DIR, exist_ok=True)
os.makedirs(Path(settings.STAGING_DB_PATH).parent, exist_ok=True)
os.makedirs(settings.LOG_DIR, exist_ok=True)
