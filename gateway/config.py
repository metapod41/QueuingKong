from functools import lru_cache

from pydantic_settings import SettingsConfigDict

from core.config import BaseServiceSettings, Port


class GatewaySettings(BaseServiceSettings):
    model_config = SettingsConfigDict(env_prefix="GATEWAY_")

    service_name: str = "gateway"
    port: Port = 8000


@lru_cache
def get_settings() -> GatewaySettings:
    return GatewaySettings()
