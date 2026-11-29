from functools import lru_cache

from pydantic_settings import SettingsConfigDict

from core.config import BaseServiceSettings, Port


class UserServiceSettings(BaseServiceSettings):
    model_config = SettingsConfigDict(env_prefix="USER_SERVICE_")

    service_name: str = "user-service"
    port: Port = 8001
    seed_demo_data: bool = True


@lru_cache
def get_settings() -> UserServiceSettings:
    return UserServiceSettings()
