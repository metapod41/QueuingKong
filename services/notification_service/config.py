from functools import lru_cache

from pydantic_settings import SettingsConfigDict

from core.config import BaseServiceSettings, Port


class NotificationServiceSettings(BaseServiceSettings):
    model_config = SettingsConfigDict(env_prefix="NOTIFICATION_SERVICE_")

    service_name: str = "notification-service"
    port: Port = 8003


@lru_cache
def get_settings() -> NotificationServiceSettings:
    return NotificationServiceSettings()
