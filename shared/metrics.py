"""Shared CloudWatch Embedded Metric Format (EMF) metrics utility.

Emits structured JSON to stdout that CloudWatch automatically extracts
as custom metrics.  No boto3 ``put_metric_data`` calls are needed.

Service-specific namespaces:
- TRAMPipeline/IngestionService
- TRAMPipeline/ProcessingService
- TRAMPipeline/APIGateway
"""

import json
import time


class CloudWatchMetrics:
    """Emit metrics via CloudWatch Embedded Metric Format (EMF).

    Each instance is scoped to a *namespace* (e.g.
    ``"TRAMPipeline/IngestionService"``) and a *service* label that is
    automatically added as a ``Service`` dimension on every metric.

    Args:
        namespace: CloudWatch metric namespace.
        service: Value for the ``Service`` dimension.
    """

    def __init__(self, namespace: str, service: str) -> None:
        self.namespace = namespace
        self.service = service

    def emit(
        self,
        metric_name: str,
        value: float,
        unit: str = "None",
        dimensions: dict[str, str] | None = None,
    ) -> None:
        """Emit a single metric as an EMF JSON line to stdout.

        Args:
            metric_name: CloudWatch metric name.
            value: Numeric metric value.
            unit: CloudWatch unit (default ``"None"``).
            dimensions: Extra dimensions merged with the default
                ``Service`` dimension.
        """
        dims = {"Service": self.service}
        if dimensions:
            dims.update(dimensions)

        emf_payload = {
            "_aws": {
                "Timestamp": int(time.time() * 1000),
                "CloudWatchMetrics": [
                    {
                        "Namespace": self.namespace,
                        "Dimensions": [list(dims.keys())],
                        "Metrics": [{"Name": metric_name, "Unit": unit}],
                    }
                ],
            },
            **dims,
            metric_name: value,
        }
        print(json.dumps(emf_payload))

    def emit_batch(
        self,
        metrics: dict[str, tuple[float, str]],
        dimensions: dict[str, str] | None = None,
    ) -> None:
        """Emit multiple metrics in a single EMF JSON line to stdout.

        Args:
            metrics: Mapping of metric name → ``(value, unit)`` tuples.
            dimensions: Extra dimensions merged with the default
                ``Service`` dimension.
        """
        dims = {"Service": self.service}
        if dimensions:
            dims.update(dimensions)

        metric_defs = [
            {"Name": name, "Unit": unit} for name, (_, unit) in metrics.items()
        ]
        metric_values = {name: value for name, (value, _) in metrics.items()}

        emf_payload = {
            "_aws": {
                "Timestamp": int(time.time() * 1000),
                "CloudWatchMetrics": [
                    {
                        "Namespace": self.namespace,
                        "Dimensions": [list(dims.keys())],
                        "Metrics": metric_defs,
                    }
                ],
            },
            **dims,
            **metric_values,
        }
        print(json.dumps(emf_payload))
