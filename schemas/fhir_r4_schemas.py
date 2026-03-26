"""Schema registry for flattened FHIR resource Delta tables.

For the local lab starter pipeline, this registry is intentionally minimal.
If a resource type is not present in SCHEMA_REGISTRY, PyArrow infers the
schema from records.
"""

SCHEMA_REGISTRY = {}
