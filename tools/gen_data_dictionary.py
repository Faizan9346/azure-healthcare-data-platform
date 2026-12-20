"""Regenerates docs/data_dictionary.md from the Delta tables in the lake (run after the pipeline)."""
from pathlib import Path
from deltalake import DeltaTable
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.common import LAKE_ROOT, REPO

LAYERS = [("silver", ["organizations", "providers", "patients", "encounters", "conditions", "observations", "medications", "procedures"]),
          ("gold", ["dim_patient", "dim_provider", "fact_encounter", "fact_observation", "fact_medication", "healthcare_kpis"])]
L = ["# Data dictionary", "", "_Generated from the real Delta schemas by `tools/gen_data_dictionary.py`. "
     "Source field meanings follow the Synthea CSV format. Bronze tables hold the source columns as strings plus "
     "`_source_file`, `_ingestion_ts`, `_batch_id`._", ""]
for layer, tabs in LAYERS:
    L += [f"## {layer.title()}", ""]
    for t in tabs:
        tbl = DeltaTable(f"{LAKE_ROOT}/{layer}/{t}").to_pyarrow_table()
        L += [f"### {layer}/{t}  ({tbl.num_rows:,} rows)", "", "| column | type |", "|---|---|"]
        L += [f"| `{f.name}` | {str(f.type).replace(chr(10), '')} |" for f in tbl.schema]
        L += [""]
(REPO / "docs" / "data_dictionary.md").write_text("\n".join(L))
print("written")
