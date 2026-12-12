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
    for name in ("uvicorn", "uvicorn.error"):
        logger = logging.getLogger(name)
        assert logger.level == logging.WARNING
        assert logger.handlers == []  # Uvicorn's own handlers are replaced
        assert logger.propagate is True
    # Uvicorn's access log is replaced by RequestContextMiddleware's structured one.
    assert logging.getLogger("uvicorn.access").propagate is False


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


def test_a_slow_log_destination_does_not_block_the_caller() -> None:
    """Logging must never stall the event loop, even if stdout is slow or blocked."""
    import time

    from core import logging as qk_logging

    class SlowStream(io.StringIO):
        def write(self, text: str) -> int:
            time.sleep(0.2)  # a stuck pipe or log collector
            return super().write(text)

    configure_logging("gateway", "INFO")
    slow = SlowStream()
    qk_logging._listener.handlers[0].setStream(slow)

    started = time.perf_counter()
    for i in range(5):
        logging.getLogger("x").warning("line %d", i)
    assert time.perf_counter() - started < 0.05  # 5 writes x 0.2 s would be 1 s if synchronous

    qk_logging._stop_listener()  # drains the queue
    assert slow.getvalue().count("line ") == 5
    configure_logging("gateway", "INFO")


def test_a_full_log_queue_drops_instead_of_blocking() -> None:
    import queue as queue_module

    from core.logging import DroppingQueueHandler

    handler = DroppingQueueHandler(queue_module.Queue(maxsize=2))
    before = DroppingQueueHandler.dropped
    for i in range(5):
        handler.handle(logging.LogRecord("x", logging.INFO, __file__, 1, f"m{i}", None, None))
    assert DroppingQueueHandler.dropped - before == 3
