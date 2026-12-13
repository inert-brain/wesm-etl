import json
import os
from pyspark.sql import DataFrame


def export_dashboard_json(
    regional_prices_df: DataFrame,
    health: dict,
    out_dir: str = "/app/dashboard/data"
):
    os.makedirs(out_dir, exist_ok=True)

    records = []
    for row in regional_prices_df.orderBy("region_name", "time_interval").collect():
        item = row.asDict()
        item["time_interval"] = row.time_interval.isoformat()
        records.append(item)

    with open(os.path.join(out_dir, "regional_prices.json"), "w") as f:
        json.dump(records, f, indent=2)

    with open(os.path.join(out_dir, "pipeline_health.json"), "w") as f:
        json.dump(health, f, indent=2)

    print(f"Exported {len(records)} rows and pipeline_health.json to {out_dir}")
