from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake


def write_silver_tables(
    tables: dict[str, pa.Table],
    silver_dir: str = "data/silver",
    mode: str = "overwrite",
) -> None:
    """Write one Delta table per FHIR resource type to the silver layer."""
    silver_path = Path(silver_dir)
    silver_path.mkdir(parents=True, exist_ok=True)

    for table_name, arrow_table in sorted(tables.items()):
        table_path = str(silver_path / table_name)
        print(f"Writing {table_name}: {arrow_table.num_rows} rows -> {table_path}")
        write_deltalake(table_path, arrow_table, mode=mode)

    print(f"\nWrote {len(tables)} Delta tables to {silver_dir}/")


def list_silver_tables(silver_dir: str = "data/silver") -> list[str]:
    """Return summary strings for Delta tables found in the silver layer."""
    silver_path = Path(silver_dir)
    if not silver_path.exists():
        return []

    summaries: list[str] = []
    for child in sorted(silver_path.iterdir()):
        if not child.is_dir():
            continue
        if (child / "_delta_log").exists():
            dt = DeltaTable(str(child))
            row_count = dt.to_pyarrow_table().num_rows
            summaries.append(f"{child.name}: {row_count} rows (v{dt.version()})")
    return summaries
