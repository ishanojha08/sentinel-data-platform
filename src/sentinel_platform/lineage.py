"""Valid OpenLineage-like run lifecycle events persisted in a transactional outbox."""
from __future__ import annotations

from datetime import datetime, timezone

from sentinel_platform.spec import PipelineSpec

PRODUCER = "https://github.com/example/sentinel-self-service-data-platform"
SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"


def make_lineage_event(run_id: str, spec: PipelineSpec, event_type: str, namespace: str, now: float) -> dict:
    if event_type not in {"START","COMPLETE","FAIL","ABORT"}:
        raise ValueError("invalid OpenLineage event")
    return {
        "eventType":event_type,
        "eventTime":datetime.fromtimestamp(now,tz=timezone.utc).isoformat(timespec="milliseconds"),
        "run":{"runId":run_id,"facets":{}},
        "job":{"namespace":namespace,"name":f"{spec.team}.{spec.name}","facets":{}},
        "inputs":[{"namespace":f"{namespace}/{spec.team}","name":spec.source_dataset,"facets":{}}],
        "outputs":[{"namespace":f"{namespace}/{spec.team}","name":spec.output_dataset,"facets":{}}],
        "producer":PRODUCER,
        "schemaURL":SCHEMA,
    }
