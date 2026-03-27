"""Unit tests for shared.logging module."""

import json

import structlog

from shared.logging import configure_logging, get_logger


class TestConfigureLogging:
    """Tests for configure_logging()."""

    def test_configures_structlog_without_error(self):
        """configure_logging should complete without raising."""
        configure_logging("test_service")

    def test_logger_emits_valid_json(self, capsys):
        """After configuration, a log call should produce valid JSON on stdout."""
        configure_logging("test_service")
        logger = get_logger("test_service")
        logger.info("hello")

        captured = capsys.readouterr()
        entry = json.loads(captured.out.strip())
        assert isinstance(entry, dict)

    def test_log_entry_contains_required_fields(self, capsys):
        """Every log entry must include timestamp, level, service, and event."""
        configure_logging("test_service")
        logger = get_logger("test_service")
        logger.info("test_event")

        captured = capsys.readouterr()
        entry = json.loads(captured.out.strip())

        assert "timestamp" in entry
        assert entry["level"] == "info"
        assert entry["service"] == "test_service"
        assert entry["event"] == "test_event"

    def test_log_entry_includes_bound_request_id(self, capsys):
        """Binding request_id should appear in the JSON output."""
        configure_logging("test_service")
        logger = get_logger("test_service").bind(request_id="req-123")
        logger.info("with_request_id")

        captured = capsys.readouterr()
        entry = json.loads(captured.out.strip())

        assert entry["request_id"] == "req-123"

    def test_timestamp_is_iso_format(self, capsys):
        """Timestamp should be in ISO-8601 format."""
        configure_logging("test_service")
        logger = get_logger("test_service")
        logger.info("ts_check")

        captured = capsys.readouterr()
        entry = json.loads(captured.out.strip())

        # ISO timestamps contain 'T' separator and end with timezone info or 'Z'
        ts = entry["timestamp"]
        assert "T" in ts


class TestGetLogger:
    """Tests for get_logger()."""

    def test_returns_bound_logger(self):
        """get_logger should return a structlog BoundLogger."""
        configure_logging("my_service")
        logger = get_logger("my_service")
        # structlog bound loggers expose standard level methods
        assert callable(getattr(logger, "info", None))
        assert callable(getattr(logger, "warning", None))
        assert callable(getattr(logger, "error", None))

    def test_different_service_names_produce_distinct_entries(self, capsys):
        """Loggers with different service names should emit different service values."""
        configure_logging("svc_a")

        logger_a = get_logger("svc_a")
        logger_a.info("from_a")
        out_a = capsys.readouterr().out.strip()

        logger_b = get_logger("svc_b")
        logger_b.info("from_b")
        out_b = capsys.readouterr().out.strip()

        assert json.loads(out_a)["service"] == "svc_a"
        assert json.loads(out_b)["service"] == "svc_b"

    def test_extra_context_appears_in_log(self, capsys):
        """Extra key-value pairs bound to the logger should appear in output."""
        configure_logging("test_service")
        logger = get_logger("test_service").bind(geo="US", contract_id="C-42")
        logger.info("extra_ctx")

        captured = capsys.readouterr()
        entry = json.loads(captured.out.strip())

        assert entry["geo"] == "US"
        assert entry["contract_id"] == "C-42"
