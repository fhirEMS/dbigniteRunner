# DBIgnite Local Home Lab — Setup & Instructions

## Purpose

This project mocks the Delta tables that Databricks **DBIgnite** produces from FHIR R4 bundles, running entirely on your local machine with **no paid Databricks subscription or cloud compute required**. The stack uses `delta-rs` (the `deltalake` Python package) for writing Delta tables and **DuckDB** for SQL analytics — no JVM, no Spark.

---

## Architecture Overview

```
Synthea FHIR Bundles (JSON)
        │
        ▼
  Python Ingest Layer
  (parse JSON, flatten resources, add bundleUUID)
        │
        ▼
  delta-rs / deltalake
  (write Delta tables to local filesystem)
        │
        ├── data/bronze/   ← raw FHIR JSON (landing zone)
        ├── data/silver/   ← flattened resource Delta tables
        │     ├── patient/
        │     ├── encounter/
        │     ├── condition/
        │     ├── observation/
        │     ├── medication_request/
        │     ├── procedure/
        │     ├── claim/
        │     ├── diagnostic_report/
        │     ├── allergy_intolerance/
        │     ├── care_plan/
        │     ├── care_team/
        │     └── ...
        └── data/gold/     ← aggregated analytics views
              ├── patient_longitudinal/
              └── encounter_summary/

  DuckDB (query engine)
  ── delta_scan() reads the silver/gold Delta tables via SQL
```

This mirrors the **medallion architecture** (bronze → silver → gold) that DBIgnite targets on Databricks.

---

## Prerequisites

### Python Environment

```bash
python -m venv .venv
source .venv/bin/activate   # Linux/macOS
# .venv\Scripts\activate    # Windows

pip install deltalake pyarrow duckdb pandas
```

### Synthea (Synthetic FHIR Data Generator)

Synthea generates realistic FHIR R4 patient bundles for testing.

```bash
# Requires Java 11+
git clone https://github.com/synthetichealth/synthea.git
cd synthea
./gradlew build check test

# Generate 100 patients as FHIR R4 transaction bundles
./run_synthea -p 100 --exporter.fhir.export=true \
    --exporter.fhir.transaction_bundle=true \
    --exporter.fhir.upload=false

# Output lands in: synthea/output/fhir/
# Each file: FirstName_LastName_UUID.json (one bundle per patient)
```

Copy the generated JSON files into your project's `data/bronze/` directory.

---

## Project Directory Structure

```
dbIgniteRunner/
├── DBIGNITE_LOCAL_LAB.md        ← this file
├── requirements.txt
├── data/
│   ├── bronze/                  ← raw Synthea FHIR JSON bundles
│   ├── silver/                  ← Delta tables (one per resource type)
│   └── gold/                    ← aggregated Delta tables
├── schemas/
│   └── fhir_r4_schemas.py      ← PyArrow schema definitions per resource
├── ingest/
│   ├── bundle_parser.py         ← parse FHIR bundles, extract resources
│   ├── resource_flattener.py    ← flatten nested FHIR structs
│   └── delta_writer.py          ← write flattened resources to Delta
├── queries/
│   └── duckdb_analytics.sql     ← sample DuckDB queries against silver/gold
└── notebooks/                   ← optional Jupyter notebooks for exploration
```

---

## How DBIgnite Works (What We Are Mocking)

DBIgnite's core pipeline does three things:

1. **Read** FHIR bundles (JSON or NDJSON) from a source directory
2. **Extract & flatten** each `Bundle.entry[].resource` by `resourceType`, adding a `bundleUUID` column for lineage tracking
3. **Write** one Delta table per resource type via `bulk_table_write()`

### DBIgnite API (for reference — runs on Databricks only)

```python
from dbignite.readers import read_from_directory, FhirSchemaModel, FhirFormat

# Read bundles
bundle = read_from_directory(
    path="/path/to/fhir/data",
    fhir_format=FhirFormat.NDJSON  # or FhirFormat.JSON
)

# Write all resources to Delta tables
bundle.bulk_table_write(
    location="hls_healthcare.hls_dev",
    write_mode="overwrite",
    columns=["Patient", "Encounter", "Condition", "Observation"]
)
```

Our local mock replicates the **output** of this pipeline — the Delta tables themselves — using `deltalake` + `pyarrow` instead of PySpark.

---

## Silver Layer Schemas (PyArrow)

Below are the PyArrow schema definitions for the core FHIR R4 resources that DBIgnite produces. Each table includes a `bundleUUID` column for bundle-level traceability.

### Patient

```python
import pyarrow as pa

patient_schema = pa.schema([
    pa.field("bundleUUID", pa.string(), nullable=False),
    pa.field("id", pa.string()),
    pa.field("meta", pa.struct([
        pa.field("versionId", pa.string()),
        pa.field("lastUpdated", pa.string()),
        pa.field("profile", pa.list_(pa.string())),
    ])),
    pa.field("identifier", pa.list_(pa.struct([
        pa.field("system", pa.string()),
        pa.field("value", pa.string()),
        pa.field("type", pa.struct([
            pa.field("coding", pa.list_(pa.struct([
                pa.field("system", pa.string()),
                pa.field("code", pa.string()),
                pa.field("display", pa.string()),
            ]))),
            pa.field("text", pa.string()),
        ])),
    ]))),
    pa.field("name", pa.list_(pa.struct([
        pa.field("use", pa.string()),
        pa.field("family", pa.string()),
        pa.field("given", pa.list_(pa.string())),
        pa.field("prefix", pa.list_(pa.string())),
        pa.field("suffix", pa.list_(pa.string())),
    ]))),
    pa.field("telecom", pa.list_(pa.struct([
        pa.field("system", pa.string()),   # phone | email | fax
        pa.field("value", pa.string()),
        pa.field("use", pa.string()),      # home | work | mobile
    ]))),
    pa.field("gender", pa.string()),
    pa.field("birthDate", pa.string()),
    pa.field("deceasedBoolean", pa.bool_()),
    pa.field("deceasedDateTime", pa.string()),
    pa.field("address", pa.list_(pa.struct([
        pa.field("use", pa.string()),
        pa.field("line", pa.list_(pa.string())),
        pa.field("city", pa.string()),
        pa.field("state", pa.string()),
        pa.field("postalCode", pa.string()),
        pa.field("country", pa.string()),
    ]))),
    pa.field("maritalStatus", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
        pa.field("text", pa.string()),
    ])),
    pa.field("multipleBirthBoolean", pa.bool_()),
    pa.field("multipleBirthInteger", pa.int32()),
    pa.field("communication", pa.list_(pa.struct([
        pa.field("language", pa.struct([
            pa.field("coding", pa.list_(pa.struct([
                pa.field("system", pa.string()),
                pa.field("code", pa.string()),
                pa.field("display", pa.string()),
            ]))),
            pa.field("text", pa.string()),
        ])),
    ]))),
    pa.field("extension", pa.list_(pa.struct([
        pa.field("url", pa.string()),
        pa.field("valueString", pa.string()),
        pa.field("valueCode", pa.string()),
        pa.field("valueDecimal", pa.float64()),
        pa.field("valueAddress", pa.struct([
            pa.field("city", pa.string()),
            pa.field("state", pa.string()),
            pa.field("country", pa.string()),
        ])),
    ]))),
])
```

### Encounter

```python
encounter_schema = pa.schema([
    pa.field("bundleUUID", pa.string(), nullable=False),
    pa.field("id", pa.string()),
    pa.field("status", pa.string()),       # planned | arrived | in-progress | finished
    pa.field("class", pa.struct([
        pa.field("system", pa.string()),
        pa.field("code", pa.string()),     # AMB | EMER | IMP | SS | VR
        pa.field("display", pa.string()),
    ])),
    pa.field("type", pa.list_(pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
        pa.field("text", pa.string()),
    ]))),
    pa.field("subject", pa.struct([
        pa.field("reference", pa.string()),   # Patient/uuid
        pa.field("display", pa.string()),
    ])),
    pa.field("participant", pa.list_(pa.struct([
        pa.field("type", pa.list_(pa.struct([
            pa.field("coding", pa.list_(pa.struct([
                pa.field("system", pa.string()),
                pa.field("code", pa.string()),
                pa.field("display", pa.string()),
            ]))),
            pa.field("text", pa.string()),
        ]))),
        pa.field("individual", pa.struct([
            pa.field("reference", pa.string()),
            pa.field("display", pa.string()),
        ])),
    ]))),
    pa.field("period", pa.struct([
        pa.field("start", pa.string()),
        pa.field("end", pa.string()),
    ])),
    pa.field("reasonCode", pa.list_(pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
    ]))),
    pa.field("serviceProvider", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
])
```

### Condition

```python
condition_schema = pa.schema([
    pa.field("bundleUUID", pa.string(), nullable=False),
    pa.field("id", pa.string()),
    pa.field("clinicalStatus", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
        ]))),
    ])),
    pa.field("verificationStatus", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
        ]))),
    ])),
    pa.field("category", pa.list_(pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
    ]))),
    pa.field("code", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),   # http://snomed.info/sct
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
        pa.field("text", pa.string()),
    ])),
    pa.field("subject", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
    pa.field("encounter", pa.struct([
        pa.field("reference", pa.string()),
    ])),
    pa.field("onsetDateTime", pa.string()),
    pa.field("abatementDateTime", pa.string()),
    pa.field("recordedDate", pa.string()),
])
```

### Observation

```python
observation_schema = pa.schema([
    pa.field("bundleUUID", pa.string(), nullable=False),
    pa.field("id", pa.string()),
    pa.field("status", pa.string()),       # final | preliminary | amended
    pa.field("category", pa.list_(pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),   # vital-signs | laboratory | survey
            pa.field("display", pa.string()),
        ]))),
    ]))),
    pa.field("code", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),   # http://loinc.org
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
        pa.field("text", pa.string()),
    ])),
    pa.field("subject", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
    pa.field("encounter", pa.struct([
        pa.field("reference", pa.string()),
    ])),
    pa.field("effectiveDateTime", pa.string()),
    pa.field("issued", pa.string()),
    pa.field("valueQuantity", pa.struct([
        pa.field("value", pa.float64()),
        pa.field("unit", pa.string()),
        pa.field("system", pa.string()),
        pa.field("code", pa.string()),
    ])),
    pa.field("valueCodeableConcept", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
        pa.field("text", pa.string()),
    ])),
    pa.field("valueString", pa.string()),
    pa.field("component", pa.list_(pa.struct([
        pa.field("code", pa.struct([
            pa.field("coding", pa.list_(pa.struct([
                pa.field("system", pa.string()),
                pa.field("code", pa.string()),
                pa.field("display", pa.string()),
            ]))),
            pa.field("text", pa.string()),
        ])),
        pa.field("valueQuantity", pa.struct([
            pa.field("value", pa.float64()),
            pa.field("unit", pa.string()),
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
        ])),
    ]))),
])
```

### MedicationRequest

```python
medication_request_schema = pa.schema([
    pa.field("bundleUUID", pa.string(), nullable=False),
    pa.field("id", pa.string()),
    pa.field("status", pa.string()),       # active | completed | stopped | cancelled
    pa.field("intent", pa.string()),       # order | plan | proposal
    pa.field("medicationCodeableConcept", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),   # http://www.nlm.nih.gov/research/umls/rxnorm
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
        pa.field("text", pa.string()),
    ])),
    pa.field("subject", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
    pa.field("encounter", pa.struct([
        pa.field("reference", pa.string()),
    ])),
    pa.field("authoredOn", pa.string()),
    pa.field("requester", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
    pa.field("reasonReference", pa.list_(pa.struct([
        pa.field("reference", pa.string()),
    ]))),
    pa.field("dosageInstruction", pa.list_(pa.struct([
        pa.field("sequence", pa.int32()),
        pa.field("text", pa.string()),
        pa.field("timing", pa.struct([
            pa.field("repeat", pa.struct([
                pa.field("frequency", pa.int32()),
                pa.field("period", pa.float64()),
                pa.field("periodUnit", pa.string()),
            ])),
        ])),
        pa.field("doseAndRate", pa.list_(pa.struct([
            pa.field("type", pa.struct([
                pa.field("coding", pa.list_(pa.struct([
                    pa.field("system", pa.string()),
                    pa.field("code", pa.string()),
                    pa.field("display", pa.string()),
                ]))),
            ])),
            pa.field("doseQuantity", pa.struct([
                pa.field("value", pa.float64()),
                pa.field("unit", pa.string()),
                pa.field("system", pa.string()),
                pa.field("code", pa.string()),
            ])),
        ]))),
    ]))),
])
```

### Procedure

```python
procedure_schema = pa.schema([
    pa.field("bundleUUID", pa.string(), nullable=False),
    pa.field("id", pa.string()),
    pa.field("status", pa.string()),       # completed | in-progress | not-done
    pa.field("code", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),   # http://snomed.info/sct
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
        pa.field("text", pa.string()),
    ])),
    pa.field("subject", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
    pa.field("encounter", pa.struct([
        pa.field("reference", pa.string()),
    ])),
    pa.field("performedPeriod", pa.struct([
        pa.field("start", pa.string()),
        pa.field("end", pa.string()),
    ])),
    pa.field("performedDateTime", pa.string()),
    pa.field("reasonReference", pa.list_(pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ]))),
    pa.field("location", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
])
```

### Claim

```python
claim_schema = pa.schema([
    pa.field("bundleUUID", pa.string(), nullable=False),
    pa.field("id", pa.string()),
    pa.field("status", pa.string()),       # active | cancelled | draft
    pa.field("type", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),   # institutional | professional | pharmacy
        ]))),
    ])),
    pa.field("use", pa.string()),          # claim | preauthorization | predetermination
    pa.field("patient", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
    pa.field("billablePeriod", pa.struct([
        pa.field("start", pa.string()),
        pa.field("end", pa.string()),
    ])),
    pa.field("created", pa.string()),
    pa.field("provider", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
    pa.field("priority", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
        ]))),
    ])),
    pa.field("insurance", pa.list_(pa.struct([
        pa.field("sequence", pa.int32()),
        pa.field("focal", pa.bool_()),
        pa.field("coverage", pa.struct([
            pa.field("reference", pa.string()),
            pa.field("display", pa.string()),
        ])),
    ]))),
    pa.field("item", pa.list_(pa.struct([
        pa.field("sequence", pa.int32()),
        pa.field("productOrService", pa.struct([
            pa.field("coding", pa.list_(pa.struct([
                pa.field("system", pa.string()),
                pa.field("code", pa.string()),
                pa.field("display", pa.string()),
            ]))),
        ])),
        pa.field("encounter", pa.list_(pa.struct([
            pa.field("reference", pa.string()),
        ]))),
        pa.field("net", pa.struct([
            pa.field("value", pa.float64()),
            pa.field("currency", pa.string()),
        ])),
    ]))),
    pa.field("total", pa.struct([
        pa.field("value", pa.float64()),
        pa.field("currency", pa.string()),
    ])),
])
```

### DiagnosticReport

```python
diagnostic_report_schema = pa.schema([
    pa.field("bundleUUID", pa.string(), nullable=False),
    pa.field("id", pa.string()),
    pa.field("status", pa.string()),       # final | preliminary | registered
    pa.field("category", pa.list_(pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
    ]))),
    pa.field("code", pa.struct([
        pa.field("coding", pa.list_(pa.struct([
            pa.field("system", pa.string()),   # http://loinc.org
            pa.field("code", pa.string()),
            pa.field("display", pa.string()),
        ]))),
        pa.field("text", pa.string()),
    ])),
    pa.field("subject", pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ])),
    pa.field("encounter", pa.struct([
        pa.field("reference", pa.string()),
    ])),
    pa.field("effectiveDateTime", pa.string()),
    pa.field("issued", pa.string()),
    pa.field("performer", pa.list_(pa.struct([
        pa.field("reference", pa.string()),
        pa.field("display", pa.string()),
    ]))),
    pa.field("result", pa.list_(pa.struct([
        pa.field("reference", pa.string()),   # Observation/uuid
        pa.field("display", pa.string()),
    ]))),
    pa.field("presentedForm", pa.list_(pa.struct([
        pa.field("contentType", pa.string()),
        pa.field("data", pa.string()),
    ]))),
])
```

---

## Step-by-Step Implementation

### Step 1: Parse Synthea Bundles

Create `ingest/bundle_parser.py`:

```python
import json
import uuid
from pathlib import Path
from typing import Iterator

def parse_bundles(bronze_dir: str) -> Iterator[tuple[str, str, dict]]:
    """
    Yield (bundle_uuid, resource_type, resource_dict)
    for every entry in every bundle JSON file.
    """
    for fhir_file in Path(bronze_dir).glob("*.json"):
        bundle = json.loads(fhir_file.read_text())
        bundle_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, fhir_file.name))

        if bundle.get("resourceType") != "Bundle":
            continue

        for entry in bundle.get("entry", []):
            resource = entry.get("resource", {})
            resource_type = resource.get("resourceType")
            if resource_type:
                yield bundle_uuid, resource_type, resource
```

### Step 2: Flatten Resources into PyArrow Tables

Create `ingest/resource_flattener.py`:

```python
import pyarrow as pa
from collections import defaultdict

# Import your schemas (from schemas/fhir_r4_schemas.py)
from schemas.fhir_r4_schemas import SCHEMA_REGISTRY

def flatten_to_arrow(
    parsed_resources: list[tuple[str, str, dict]]
) -> dict[str, pa.Table]:
    """
    Group resources by type, then build one PyArrow Table per type.
    Returns: {"patient": pa.Table, "encounter": pa.Table, ...}
    """
    grouped = defaultdict(list)
    for bundle_uuid, resource_type, resource in parsed_resources:
        resource["bundleUUID"] = bundle_uuid
        # Normalize key: Patient -> patient, MedicationRequest -> medication_request
        table_name = _to_snake_case(resource_type)
        grouped[table_name].append(resource)

    tables = {}
    for table_name, records in grouped.items():
        schema = SCHEMA_REGISTRY.get(table_name)
        if schema:
            # PyArrow can infer from dicts when schema is provided
            tables[table_name] = pa.Table.from_pylist(records, schema=schema)
        else:
            # Fallback: let PyArrow infer the schema (less precise)
            tables[table_name] = pa.Table.from_pylist(records)
    return tables


def _to_snake_case(name: str) -> str:
    """CamelCase to snake_case: MedicationRequest -> medication_request"""
    import re
    return re.sub(r'(?<!^)(?=[A-Z])', '_', name).lower()
```

### Step 3: Write Delta Tables

Create `ingest/delta_writer.py`:

```python
from deltalake import write_deltalake, DeltaTable
from pathlib import Path
import pyarrow as pa

def write_silver_tables(
    tables: dict[str, pa.Table],
    silver_dir: str = "data/silver",
    mode: str = "overwrite"
):
    """Write one Delta table per FHIR resource type to the silver layer."""
    silver_path = Path(silver_dir)
    silver_path.mkdir(parents=True, exist_ok=True)

    for table_name, arrow_table in tables.items():
        table_path = str(silver_path / table_name)
        print(f"Writing {table_name}: {arrow_table.num_rows} rows -> {table_path}")

        write_deltalake(
            table_path,
            arrow_table,
            mode=mode,
            # Optional: partition large tables
            # partition_by=["status"],
        )

    print(f"\nWrote {len(tables)} Delta tables to {silver_dir}/")


def list_silver_tables(silver_dir: str = "data/silver") -> list[str]:
    """List all Delta tables in the silver layer."""
    silver_path = Path(silver_dir)
    tables = []
    for child in sorted(silver_path.iterdir()):
        if (child / "_delta_log").exists():
            dt = DeltaTable(str(child))
            tables.append(f"{child.name}: {dt.to_pyarrow_table().num_rows} rows (v{dt.version()})")
    return tables
```

### Step 4: Run the Full Pipeline

Create `run_pipeline.py`:

```python
#!/usr/bin/env python3
"""
Local DBIgnite mock pipeline.
Reads Synthea FHIR bundles from data/bronze/,
flattens them, and writes Delta tables to data/silver/.
"""
from ingest.bundle_parser import parse_bundles
from ingest.resource_flattener import flatten_to_arrow
from ingest.delta_writer import write_silver_tables, list_silver_tables

def main():
    # 1. Parse all FHIR bundles from bronze
    print("Parsing FHIR bundles from data/bronze/ ...")
    resources = list(parse_bundles("data/bronze"))
    print(f"  Extracted {len(resources)} resources")

    # 2. Flatten into PyArrow tables
    print("Flattening resources into Arrow tables ...")
    tables = flatten_to_arrow(resources)
    for name, tbl in tables.items():
        print(f"  {name}: {tbl.num_rows} rows, {tbl.num_columns} columns")

    # 3. Write Delta tables to silver
    print("Writing Delta tables to data/silver/ ...")
    write_silver_tables(tables, silver_dir="data/silver", mode="overwrite")

    # 4. Verify
    print("\n--- Silver Layer Summary ---")
    for info in list_silver_tables("data/silver"):
        print(f"  {info}")

if __name__ == "__main__":
    main()
```

---

## Querying with DuckDB

Once your Delta tables are written, query them with DuckDB — no Spark required.

### Interactive Python

```python
import duckdb

con = duckdb.connect()

# Basic scan
con.sql("SELECT * FROM delta_scan('data/silver/patient') LIMIT 5").show()

# Access nested struct fields with dot notation
con.sql("""
    SELECT
        id,
        name[1].family          AS last_name,
        name[1].given[1]        AS first_name,
        gender,
        birthDate
    FROM delta_scan('data/silver/patient')
    LIMIT 10
""").show()

# Join across resource tables using bundleUUID
con.sql("""
    SELECT
        p.id                               AS patient_id,
        p.name[1].family                   AS last_name,
        e.status                           AS encounter_status,
        e.type[1].coding[1].display        AS encounter_type,
        e.period.start                     AS encounter_start
    FROM delta_scan('data/silver/patient')    AS p
    JOIN delta_scan('data/silver/encounter')  AS e
        ON p.bundleUUID = e.bundleUUID
    LIMIT 20
""").show()

# Conditions per patient
con.sql("""
    SELECT
        p.name[1].family                   AS patient,
        c.code.coding[1].display           AS condition,
        c.onsetDateTime                    AS onset
    FROM delta_scan('data/silver/patient')   AS p
    JOIN delta_scan('data/silver/condition')  AS c
        ON p.bundleUUID = c.bundleUUID
    ORDER BY patient, onset
""").show()

# Aggregate: most common conditions
con.sql("""
    SELECT
        c.code.coding[1].display  AS condition_name,
        COUNT(*)                  AS frequency
    FROM delta_scan('data/silver/condition') AS c
    GROUP BY condition_name
    ORDER BY frequency DESC
    LIMIT 20
""").show()
```

### DuckDB Performance Tips

For repeated queries, attach the Delta table and pin the snapshot for metadata caching:

```python
con.sql("ATTACH 'data/silver/patient' AS patient_tbl (TYPE delta)")
con.sql("SELECT * FROM patient_tbl LIMIT 5").show()
```

---

## Gold Layer Examples

Build aggregated views for analytics by reading from silver and writing new Delta tables:

```python
import duckdb
from deltalake import write_deltalake

con = duckdb.connect()

# Patient longitudinal: one row per patient with encounter + condition counts
gold_df = con.sql("""
    SELECT
        p.id                                AS patient_id,
        p.name[1].family                    AS last_name,
        p.name[1].given[1]                  AS first_name,
        p.gender,
        p.birthDate,
        COUNT(DISTINCT e.id)                AS encounter_count,
        COUNT(DISTINCT c.id)                AS condition_count
    FROM delta_scan('data/silver/patient')       AS p
    LEFT JOIN delta_scan('data/silver/encounter') AS e
        ON p.bundleUUID = e.bundleUUID
    LEFT JOIN delta_scan('data/silver/condition')  AS c
        ON p.bundleUUID = c.bundleUUID
    GROUP BY p.id, last_name, first_name, p.gender, p.birthDate
""").arrow()

write_deltalake("data/gold/patient_longitudinal", gold_df, mode="overwrite")
```

---

## Delta Lake Features Available Locally

Everything below works identically to Databricks Delta — same file format, same transaction log:

| Feature | How |
|---|---|
| **Time travel** | `DeltaTable("path", version=2)` or `dt.load_as_version(2)` |
| **Schema enforcement** | Automatic when schema is provided to `write_deltalake()` |
| **Schema evolution** | `write_deltalake(..., schema_mode="merge")` |
| **ACID transactions** | Built-in — concurrent writes are safe |
| **Compaction** | `dt.optimize.compact()` |
| **Z-ordering** | `dt.optimize.z_order(["column"])` |
| **Vacuum** | `dt.vacuum(retention_hours=168)` |
| **History/audit** | `dt.history()` returns all commits |

---

## Transition to Databricks

When you move to a paid Databricks environment, the Delta tables you built locally are **format-compatible**. You can:

1. Upload the `data/silver/` and `data/gold/` directories to DBFS, ADLS, or S3
2. Register them as external tables in Unity Catalog
3. Query immediately with Spark SQL — no re-processing needed

Alternatively, swap in the real DBIgnite library and point it at the same Synthea bundles to compare output schemas against your local mock.

---

## Useful References

- [DBIgnite GitHub](https://github.com/databricks-industry-solutions/dbignite)
- [delta-rs Python docs](https://delta-io.github.io/delta-rs/python/)
- [DuckDB Delta extension](https://duckdb.org/docs/stable/core_extensions/delta)
- [Synthea](https://github.com/synthetichealth/synthea)
- [FHIR R4 Resource Index](https://hl7.org/fhir/R4/resourcelist.html)
- [Databricks Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)
