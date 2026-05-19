import os
from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field

# Set base directory of the project
BASE_DIR = Path(__file__).resolve().parent.parent

class Settings(BaseSettings):
    """
    Application settings loaded from environment variables and .env file.
    Uses Pydantic Settings for strong typing and validation.
    """
    model_config = SettingsConfigDict(
        env_file=os.path.join(BASE_DIR, ".env"),
        env_file_encoding="utf-8",
        extra="ignore"
    )
    
    # Gemini API Key
    GEMINI_API_KEY: str = Field(default="", validation_alias="GEMINI_API_KEY")
    GEMINI_MODEL: str = Field(default="gemini-1.5-flash", validation_alias="GEMINI_MODEL")
    

    # Custom Manual Batching configuration
    BATCH_SIZE: int = Field(default=5)
    BATCH_TIMEOUT_SECONDS: float = Field(default=3.0)
    BATCH_ENABLED: bool = Field(default=True)
    
    # API Server configuration
    HOST: str = Field(default="0.0.0.0")
    PORT: int = Field(default=8000)
    LOG_LEVEL: str = Field(default="INFO")

# Instantiated settings singleton to be imported across modules
settings = Settings()
