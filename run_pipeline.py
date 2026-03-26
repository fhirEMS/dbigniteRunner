#!/usr/bin/env python3
"""Local DBIgnite mock pipeline for bundle JSON -> Delta silver tables."""

from ingest.bundle_parser import parse_bundles
from ingest.delta_writer import list_silver_tables, write_silver_tables
from ingest.resource_flattener import flatten_to_arrow


def main() -> None:
    input_dir = "samples"
    silver_dir = "data/silver"

    print(f"Parsing FHIR bundles from {input_dir}/ ...")
    resources = list(parse_bundles(input_dir))
    print(f"  Extracted {len(resources)} resources")

    if not resources:
        print("No resources found. Ensure bundle JSON files exist in the input directory.")
        return

    print("Flattening resources into Arrow tables ...")
    tables = flatten_to_arrow(resources)
    for name, table in sorted(tables.items()):
        print(f"  {name}: {table.num_rows} rows, {table.num_columns} columns")

    print(f"Writing Delta tables to {silver_dir}/ ...")
    write_silver_tables(tables, silver_dir=silver_dir, mode="overwrite")

    print("\n--- Silver Layer Summary ---")
    for info in list_silver_tables(silver_dir):
        print(f"  {info}")


if __name__ == "__main__":
    main()
