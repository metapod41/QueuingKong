import io
import logging
import logging.config

from core.logging import ServiceNameFilter, build_logging_config, configure_logging


def test_filter_stamps_service_name() -> None:
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "hello", None, None)
    assert ServiceNameFilter("user-service").filter(record) is True
    assert record.service == "user-service"


def test_configure_logging_sets_levels_for_root_and_uvicorn() -> None:
    configure_logging("gateway", "WARNING")

    assert logging.getLogger().level == logging.WARNING
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logger = logging.getLogger(name)
        assert logger.level == logging.WARNING
        assert logger.handlers == []  # Uvicorn's own handlers are replaced
        assert logger.propagate is True


def test_output_contains_service_name_and_message() -> None:
    config = build_logging_config("product-service", "INFO")
    stream = io.StringIO()
    config["handlers"]["console"]["stream"] = stream
    logging.config.dictConfig(config)

    logging.getLogger("uvicorn.error").info("server started")
    logging.getLogger("some.module").debug("below threshold")

    output = stream.getvalue()
    assert "product-service" in output
    assert "uvicorn.error" in output
    assert "server started" in output
    assert "below threshold" not in output


def test_http_client_request_urls_are_not_logged() -> None:
    """httpx logs full URLs (with query strings that may hold secrets) at INFO."""
    config = build_logging_config("gateway", "DEBUG")
    stream = io.StringIO()
    config["handlers"]["console"]["stream"] = stream
    logging.config.dictConfig(config)

    logging.getLogger("httpx").info("HTTP Request: GET http://upstream/x?api_key=SECRET")
    logging.getLogger("httpx").warning("httpx warning still visible")

    assert "SECRET" not in stream.getvalue()
    assert "httpx warning still visible" in stream.getvalue()
