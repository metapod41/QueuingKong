from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import SettingsConfigDict

from core.config import BaseServiceSettings, Port
from gateway.routing.models import ServiceRoute

DEFAULT_SERVICES = [
    ServiceRoute(name="user-service", prefix="/api/users", upstream_url="http://127.0.0.1:8001/users"),
    ServiceRoute(name="product-service", prefix="/api/products", upstream_url="http://127.0.0.1:8002/products"),
    ServiceRoute(
        name="notification-service",
        prefix="/api/notifications",
        upstream_url="http://127.0.0.1:8003/notifications",
    ),
]


class GatewaySettings(BaseServiceSettings):
    model_config = SettingsConfigDict(env_prefix="GATEWAY_")

    service_name: str = "gateway"
    port: Port = 8000

    # Routes registered at startup. Override with a JSON list, e.g.
    # GATEWAY_SERVICES='[{"name":"user-service","prefix":"/api/users","upstream_url":"http://users:8001/users"}]'
    services: list[ServiceRoute] = Field(default_factory=lambda: list(DEFAULT_SERVICES))

    # Upstream HTTP client
    upstream_timeout_seconds: float = Field(default=10.0, gt=0, le=300)
    upstream_connect_timeout_seconds: float = Field(default=3.0, gt=0, le=60)
    upstream_max_connections: int = Field(default=100, ge=1, le=10_000)
    upstream_max_keepalive_connections: int = Field(default=20, ge=0, le=10_000)

    @model_validator(mode="after")
    def _check_pool_sizes(self) -> "GatewaySettings":
        if self.upstream_max_keepalive_connections > self.upstream_max_connections:
            raise ValueError("upstream_max_keepalive_connections cannot exceed upstream_max_connections")
        return self


@lru_cache
def get_settings() -> GatewaySettings:
    return GatewaySettings()
