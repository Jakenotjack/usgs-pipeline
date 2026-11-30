# DS4300 USGS Earthquake Pipeline

Historical AWS Learner Lab pipeline for global USGS Earthquake Catalog events with
`eventtype=earthquake` and `minmagnitude=4.5`. The January 2024 window is the
pilot; the proposed backfill is one UTC-month window at a time for 2015–2024.

No file in this repository deploys or changes AWS resources automatically.
Follow [LAB.md](LAB.md) in a live Learner Lab session.

## Architecture

1. A manually started **Step Functions Standard** workflow maps over bounded UTC
   windows at concurrency `1`.
2. **Lambda** calls the USGS count and GeoJSON query endpoints, handles one-based
   pagination and transient retries, and stores gzip source pages in **S3**.
3. Lambda publishes `complete.json` only after counts and event IDs validate.
   Replaying the same batch/window reuses the matching checkpoint.
4. **Glue 5.0 Spark** reads only page keys in committed markers, validates and
   flattens events, retains the newest update per event ID, reconciles row counts,
   and writes partitioned Snappy Parquet to a fresh run prefix.
5. An on-demand **Glue crawler** registers the successful run in the **Data
   Catalog**. **Athena** runs reconciliation and both analysis queries.
6. A local Python script or notebook renders the annual magnitude-mix chart and
   5° × 5° geographic heatmap from Athena CSV exports.
7. **CloudWatch** logs and S3 objects provide execution evidence. Existing
   Learner Lab **IAM** roles authorize service calls.

This design keeps replayable source data, uses S3's strong object read-after-write
consistency for marker handoffs, applies Spark to multiple source objects, and
uses columnar Parquet plus UTC time partitions to limit Athena scans.

## Repository

- `ingest/lambda_function.py` — self-contained Lambda source; handler
  `lambda_function.lambda_handler`.
- `etl/usgs_etl.py` — Glue Spark script.
- `workflow/state_machine.asl.json` — Standard workflow definition; replace its
  three `${...}` placeholders in the console.
- `config/pilot-2024-01.json` — pilot workflow input; replace the bucket.
- `scripts/generate_batch.py` — generates 120 monthly windows for 2015–2024.
- `sql/` — reconciliation and two required Athena aggregations.
- `viz/render_charts.py` — creates both 300-DPI PNG charts.
- `tests/test_project.py` — AWS-free contract and boundary tests.

## Local checks

Python 3.11 or newer is sufficient for repository tests:

```bash
python3 -m unittest discover -s tests -v
python3 scripts/generate_batch.py \
  --bucket ds4300-usgs-REPLACE \
  --output config/backfill-2015-2024.local.json
```

For charts, use the project virtual environment:

```bash
uv venv .venv
source .venv/bin/activate
uv pip install -r viz/requirements.txt
python viz/render_charts.py \
  --magnitude-csv viz/data/annual_magnitude_mix.csv \
  --heatmap-csv viz/data/geographic_heatmap_5deg.csv
```

## Runtime contracts

Raw pages:

```text
raw/batch_id=<id>/window=<yyyy-mm>/attempt_id=<id>/page-000001.geojson.gz
```

Committed window:

```text
control/batch_id=<id>/window=<yyyy-mm>/complete.json
```

Curated snapshot and ETL audit:

```text
curated/run_id=<id>/event_year=<yyyy>/event_month=<mm>/
control/batch_id=<id>/run_id=<id>/etl-audit.json
```

Defaults such as the 30-second HTTP timeout, 0.25-second pacing, five attempts,
and 1–16-second jittered backoff are engineering starting values,
not measured USGS limits. Change them only if pilot evidence warrants it.

## Evidence and integrity

Record real counts, request/run/query IDs, durations, object sizes, Athena bytes
scanned, and available cost data from the actual lab run. Do not present defaults
or estimates as measurements. Keep credentials and account identifiers out of
commits and screenshots.

The report should disclose the AI tool and precisely describe assistance used,
consistent with the professor's in-class permission.
