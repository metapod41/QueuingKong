from fastapi import APIRouter, Request
from pydantic import BaseModel

from core import __version__

router = APIRouter(tags=["gateway"])


class GatewayInfo(BaseModel):
    name: str
    version: str
    environment: str


@router.get("/", response_model=GatewayInfo, summary="Gateway identity")
async def gateway_info(request: Request) -> GatewayInfo:
    settings = request.app.state.settings
    return GatewayInfo(name="QueuingKong API Gateway", version=__version__, environment=settings.environment)
