"""Consistent JSON error responses.

Every error returned by any QueuingKong application has the same shape::

    {"error": {"status_code": 404, "message": "...", "details": null, "request_id": "..."}}

``request_id`` (present while a request is being handled) matches the
``X-Request-ID`` header and the logs: quoting it is how a client reports a
problem that support can then find.

Clients and, later, the gateway itself can then handle errors from any service
the same way. Unexpected exceptions are logged with their traceback but the
client only receives a generic message, so internals never leak.
"""

import logging
from http import HTTPStatus
from typing import Any

from fastapi import FastAPI, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from core.request_context import CORRELATION_ID_HEADER, REQUEST_ID_HEADER, bind_request_context, current_request_id

logger = logging.getLogger(__name__)


def error_response(
    status_code: int,
    message: str,
    details: Any = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    error: dict[str, Any] = {"status_code": status_code, "message": message, "details": details}
    if request_id := current_request_id():
        error["request_id"] = request_id
    return JSONResponse(status_code=status_code, content=jsonable_encoder({"error": error}), headers=headers)


async def http_exception_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    # Starlette raises this for unknown routes (404) and wrong methods (405) too.
    message = exc.detail if isinstance(exc.detail, str) else HTTPStatus(exc.status_code).phrase
    details = None if isinstance(exc.detail, str) else exc.detail
    return error_response(exc.status_code, message, details, headers=exc.headers)


async def validation_exception_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    # Echoing the submitted input back is unnecessary and could reflect
    # sensitive values, so keep only where and why validation failed.
    details = [
        {"location": list(err.get("loc", ())), "message": err.get("msg"), "type": err.get("type")}
        for err in exc.errors()
    ]
    return error_response(status.HTTP_422_UNPROCESSABLE_CONTENT, "Request validation failed", details)


async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    # This handler runs outside RequestContextMiddleware (Starlette calls it from
    # the outermost ServerErrorMiddleware): re-bind the request's IDs so the
    # traceback log line and the response carry them.
    request_id = getattr(request.state, "request_id", None)
    correlation_id = getattr(request.state, "correlation_id", None)
    with bind_request_context(request_id, correlation_id):
        logger.exception("Unhandled error on %s %s", request.method, request.url.path)
        headers = {}
        if request_id:
            headers[REQUEST_ID_HEADER] = request_id
        if correlation_id:
            headers[CORRELATION_ID_HEADER] = correlation_id
        return error_response(status.HTTP_500_INTERNAL_SERVER_ERROR, "Internal server error", headers=headers)


def register_exception_handlers(app: FastAPI) -> None:
    app.add_exception_handler(StarletteHTTPException, http_exception_handler)
    app.add_exception_handler(RequestValidationError, validation_exception_handler)
    app.add_exception_handler(Exception, unhandled_exception_handler)
