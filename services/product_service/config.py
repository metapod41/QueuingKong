from functools import lru_cache

from pydantic_settings import SettingsConfigDict

from core.config import BaseServiceSettings, Port


class ProductServiceSettings(BaseServiceSettings):
    model_config = SettingsConfigDict(env_prefix="PRODUCT_SERVICE_")

    service_name: str = "product-service"
    port: Port = 8002
    seed_demo_data: bool = True


@lru_cache
def get_settings() -> ProductServiceSettings:
    return ProductServiceSettings()
