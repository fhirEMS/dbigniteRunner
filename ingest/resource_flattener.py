import re
from collections import defaultdict

import pyarrow as pa

from schemas.fhir_r4_schemas import SCHEMA_REGISTRY


def flatten_to_arrow(parsed_resources: list[tuple[str, str, dict]]) -> dict[str, pa.Table]:
    """Group resources by type and build one Arrow table per resource."""
    grouped: dict[str, list[dict]] = defaultdict(list)

    for bundle_uuid, resource_type, resource in parsed_resources:
        # Avoid mutating the original dict while adding lineage metadata.
        resource_with_lineage = dict(resource)
        resource_with_lineage["bundleUUID"] = bundle_uuid

        table_name = _to_snake_case(resource_type)
        grouped[table_name].append(resource_with_lineage)

    tables: dict[str, pa.Table] = {}
    for table_name, records in grouped.items():
        schema = SCHEMA_REGISTRY.get(table_name)
        if schema is not None:
            tables[table_name] = pa.Table.from_pylist(records, schema=schema)
        else:
            tables[table_name] = pa.Table.from_pylist(records)

    return tables


def _to_snake_case(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()
