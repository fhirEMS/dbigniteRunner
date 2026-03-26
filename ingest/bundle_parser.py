import json
import uuid
from pathlib import Path
from typing import Iterator


def parse_bundles(input_dir: str) -> Iterator[tuple[str, str, dict]]:
    """Yield (bundle_uuid, resource_type, resource_dict) for each bundle entry."""
    for fhir_file in sorted(Path(input_dir).glob("*.json")):
        bundle = json.loads(fhir_file.read_text(encoding="utf-8"))
        bundle_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, fhir_file.name))

        if bundle.get("resourceType") != "Bundle":
            continue

        for entry in bundle.get("entry", []):
            resource = entry.get("resource", {})
            resource_type = resource.get("resourceType")
            if resource_type:
                yield bundle_uuid, resource_type, resource
