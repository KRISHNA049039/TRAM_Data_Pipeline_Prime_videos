"""Unit tests for shared.metrics module."""

import json

from shared.metrics import CloudWatchMetrics


class TestCloudWatchMetricsEmit:
    """Tests for CloudWatchMetrics.emit()."""

    def test_emit_produces_valid_json(self, capsys):
        """emit() should print a single valid JSON line to stdout."""
        m = CloudWatchMetrics("TRAMPipeline/IngestionService", "ingestion_service")
        m.emit("RecordsExtracted", 42, "Count")

        payload = json.loads(capsys.readouterr().out.strip())
        assert isinstance(payload, dict)

    def test_emit_contains_aws_key(self, capsys):
        """EMF payload must include the top-level _aws key."""
        m = CloudWatchMetrics("TRAMPipeline/IngestionService", "ingestion_service")
        m.emit("RecordsExtracted", 10, "Count")

        payload = json.loads(capsys.readouterr().out.strip())
        assert "_aws" in payload

    def test_emit_aws_has_timestamp_and_metrics_array(self, capsys):
        """_aws must contain Timestamp (int) and CloudWatchMetrics (list)."""
        m = CloudWatchMetrics("TRAMPipeline/IngestionService", "ingestion_service")
        m.emit("RecordsExtracted", 5, "Count")

        aws = json.loads(capsys.readouterr().out.strip())["_aws"]
        assert isinstance(aws["Timestamp"], int)
        assert isinstance(aws["CloudWatchMetrics"], list)
        assert len(aws["CloudWatchMetrics"]) == 1

    def test_emit_correct_namespace(self, capsys):
        """Namespace in the EMF block should match the constructor arg."""
        m = CloudWatchMetrics("TRAMPipeline/ProcessingService", "processing_service")
        m.emit("RecordsProcessed", 100, "Count")

        cw = json.loads(capsys.readouterr().out.strip())["_aws"]["CloudWatchMetrics"][0]
        assert cw["Namespace"] == "TRAMPipeline/ProcessingService"

    def test_emit_default_service_dimension(self, capsys):
        """Service dimension should always be present."""
        m = CloudWatchMetrics("TRAMPipeline/APIGateway", "api_gateway")
        m.emit("RequestLatency", 123.4, "Milliseconds")

        payload = json.loads(capsys.readouterr().out.strip())
        assert payload["Service"] == "api_gateway"
        cw = payload["_aws"]["CloudWatchMetrics"][0]
        assert "Service" in cw["Dimensions"][0]

    def test_emit_extra_dimensions_merged(self, capsys):
        """Extra dimensions should appear alongside Service."""
        m = CloudWatchMetrics("TRAMPipeline/IngestionService", "ingestion_service")
        m.emit("RecordsExtracted", 7, "Count", dimensions={"Geo": "US"})

        payload = json.loads(capsys.readouterr().out.strip())
        assert payload["Geo"] == "US"
        assert payload["Service"] == "ingestion_service"
        dims = payload["_aws"]["CloudWatchMetrics"][0]["Dimensions"][0]
        assert "Geo" in dims
        assert "Service" in dims

    def test_emit_metric_value_at_top_level(self, capsys):
        """The metric value must appear as a top-level key in the payload."""
        m = CloudWatchMetrics("TRAMPipeline/IngestionService", "ingestion_service")
        m.emit("ExtractionDuration", 350.5, "Milliseconds")

        payload = json.loads(capsys.readouterr().out.strip())
        assert payload["ExtractionDuration"] == 350.5

    def test_emit_metric_definition_name_and_unit(self, capsys):
        """Metrics array entry should have correct Name and Unit."""
        m = CloudWatchMetrics("TRAMPipeline/IngestionService", "ingestion_service")
        m.emit("ExtractionErrors", 2, "Count")

        metric_def = json.loads(capsys.readouterr().out.strip())["_aws"]["CloudWatchMetrics"][0]["Metrics"][0]
        assert metric_def["Name"] == "ExtractionErrors"
        assert metric_def["Unit"] == "Count"

    def test_emit_default_unit_is_none(self, capsys):
        """When no unit is specified, it should default to 'None'."""
        m = CloudWatchMetrics("TRAMPipeline/IngestionService", "ingestion_service")
        m.emit("CustomMetric", 1.0)

        metric_def = json.loads(capsys.readouterr().out.strip())["_aws"]["CloudWatchMetrics"][0]["Metrics"][0]
        assert metric_def["Unit"] == "None"


class TestCloudWatchMetricsEmitBatch:
    """Tests for CloudWatchMetrics.emit_batch()."""

    def test_emit_batch_produces_valid_json(self, capsys):
        """emit_batch() should print a single valid JSON line."""
        m = CloudWatchMetrics("TRAMPipeline/ProcessingService", "processing_service")
        m.emit_batch({
            "RecordsProcessed": (50, "Count"),
            "ProcessingDuration": (1200.0, "Milliseconds"),
        })

        payload = json.loads(capsys.readouterr().out.strip())
        assert isinstance(payload, dict)

    def test_emit_batch_contains_all_metric_values(self, capsys):
        """All metric values should appear as top-level keys."""
        m = CloudWatchMetrics("TRAMPipeline/ProcessingService", "processing_service")
        m.emit_batch({
            "RecordsProcessed": (50, "Count"),
            "RecordsExcluded": (3, "Count"),
            "ProcessingDuration": (800.0, "Milliseconds"),
        })

        payload = json.loads(capsys.readouterr().out.strip())
        assert payload["RecordsProcessed"] == 50
        assert payload["RecordsExcluded"] == 3
        assert payload["ProcessingDuration"] == 800.0

    def test_emit_batch_metric_definitions(self, capsys):
        """Metrics array should list all metrics with correct names and units."""
        m = CloudWatchMetrics("TRAMPipeline/ProcessingService", "processing_service")
        m.emit_batch({
            "RecordsProcessed": (10, "Count"),
            "ProcessingDuration": (500.0, "Milliseconds"),
        })

        cw = json.loads(capsys.readouterr().out.strip())["_aws"]["CloudWatchMetrics"][0]
        names = {md["Name"] for md in cw["Metrics"]}
        assert names == {"RecordsProcessed", "ProcessingDuration"}

    def test_emit_batch_with_extra_dimensions(self, capsys):
        """Extra dimensions should be merged into the batch payload."""
        m = CloudWatchMetrics("TRAMPipeline/ProcessingService", "processing_service")
        m.emit_batch(
            {"RecordsProcessed": (20, "Count")},
            dimensions={"Geo": "EU", "Operation": "validate"},
        )

        payload = json.loads(capsys.readouterr().out.strip())
        assert payload["Service"] == "processing_service"
        assert payload["Geo"] == "EU"
        assert payload["Operation"] == "validate"

    def test_emit_batch_correct_namespace(self, capsys):
        """Namespace should match the constructor arg in batch mode."""
        m = CloudWatchMetrics("TRAMPipeline/APIGateway", "api_gateway")
        m.emit_batch({"RequestCount": (100, "Count")})

        cw = json.loads(capsys.readouterr().out.strip())["_aws"]["CloudWatchMetrics"][0]
        assert cw["Namespace"] == "TRAMPipeline/APIGateway"

    def test_emit_batch_has_timestamp(self, capsys):
        """Batch EMF payload must include a Timestamp."""
        m = CloudWatchMetrics("TRAMPipeline/IngestionService", "ingestion_service")
        m.emit_batch({"RecordsExtracted": (5, "Count")})

        aws = json.loads(capsys.readouterr().out.strip())["_aws"]
        assert isinstance(aws["Timestamp"], int)
        assert aws["Timestamp"] > 0
