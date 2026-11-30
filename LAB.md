# Learner Lab build and run guide

This guide does not create IAM roles or deploy from your computer. Replace every
`REPLACE_...` value with what you observe in the current Learner Lab session.
Use one region for every service, normally `us-east-1`.

## 1. Start the session

1. Open **AWS Academy → Learner Lab**.
2. Press **Start Lab** and wait until the session indicator is green.
3. Press **AWS** to open the console.
4. In the top-right region selector choose **US East (N. Virginia) us-east-1**
   if that is the region available for this project.

Worked when: the console is open, the lab is green, and the region shown in the
top bar is the region you recorded.

## 2. Record existing roles; do not change IAM

1. Open **Services → IAM → Roles**.
2. Search for `LabRole`.
3. Open it only to record its role name and ARN. Do not edit it.
4. If Glue or Step Functions later offers a different existing lab-provided
   compatible role, record that name and ARN too.

The lab role cannot call `iam:CreateRole` or `iam:GetRole`. Never select a path
that creates a role, and never add an inline policy. If no compatible existing
role is selectable for a required service, stop that stage and capture the
restriction; use the documented smallest fallback only after confirming the
service is unavailable.

Worked when: you have recorded the selectable existing role names without
creating or modifying a role.

## 3. Create the private S3 bucket

1. Open **Services → S3 → Buckets → Create bucket**.
2. Choose **General purpose**.
3. Enter a globally unique name beginning `ds4300-usgs-`, for example
   `ds4300-usgs-REPLACE_TEAM_SUFFIX`.
4. Select the same region as the console.
5. Leave **Block all public access** enabled.
6. Under default encryption select **Server-side encryption with Amazon S3
   managed keys (SSE-S3)**.
7. Press **Create bucket**.
8. Open the bucket and create these folders: `scripts/etl/` and `query-results/`.

Worked when: the bucket's **Permissions** tab says public access is blocked and
its **Properties** tab shows SSE-S3 default encryption.

## 4. Create the ingestion Lambda

1. Open **Services → Lambda → Functions → Create function**.
2. Select **Author from scratch**.
3. Function name: `ds4300-usgs-ingest`.
4. Runtime: **Python 3.12**.
5. Architecture: use the displayed default architecture; record what you used.
6. Expand **Change default execution role** or **Additional settings**.
7. Select **Use an existing role → LabRole**. Do not accept “create a new role.”
8. Press **Create function**.
9. In **Code → lambda_function.py**, replace the editor contents with
   `ingest/lambda_function.py` from this repository.
10. Press **Deploy**. Leave the handler as
    `lambda_function.lambda_handler`.
11. Open **Configuration → General configuration → Edit**.
12. Set memory to **512 MB** and timeout to **2 min 0 sec**. Save.
13. Open **Configuration → Environment variables → Edit** and add:

```text
BUCKET=REPLACE_WITH_BUCKET
RAW_PREFIX=raw
CONTROL_PREFIX=control
USGS_BASE_URL=https://earthquake.usgs.gov/fdsnws/event/1
HTTP_TIMEOUT_SECONDS=30
REQUEST_PACING_SECONDS=0.25
MAX_HTTP_ATTEMPTS=5
BACKOFF_BASE_SECONDS=1
BACKOFF_MAX_SECONDS=16
MAX_QUERY_RESULTS=20000
LOG_LEVEL=INFO
```

These timeout and retry values are unmeasured starting settings, not USGS rate
limits. The function uses no VPC and no third-party package.

Worked when: the Code tab says the code is deployed, General configuration shows
512 MB / 2 minutes, and all environment variables are visible.

## 5. Run and replay the January pilot

1. In Lambda open **Test → Create new event**.
2. Name it `pilot-2024-01`.
3. Paste:

```json
{
  "batch_id": "pilot-2024-01-v1",
  "window_id": "2024-01",
  "start_time": "2024-01-01T00:00:00.000Z",
  "end_time": "2024-01-31T23:59:59.999Z",
  "event_type": "earthquake",
  "min_magnitude": 4.5,
  "page_size": 100
}
```

4. Press **Save**, then **Test**.
5. If the Test button spins, open **Monitor → View CloudWatch logs** anyway.
6. In the newest log stream find `source_count`, each `page_stored`, and
   `window_committed`. Record the Lambda request ID and actual counts.
7. Open **S3 → your bucket**. Confirm gzip pages under:

```text
raw/batch_id=pilot-2024-01-v1/window=2024-01/attempt_id=<request-id>/
```

8. Confirm this object exists and download it for inspection:

```text
control/batch_id=pilot-2024-01-v1/window=2024-01/complete.json
```

9. Run the exact same Lambda test again.
10. In CloudWatch confirm `window_replayed` appears and no new attempt page
    prefix was written.

Worked when: the marker's `source_count`, `retrieved_count`, and
`unique_event_ids` agree; its exact `page_keys` exist; the second invocation
returns `status: REPLAYED`. Evidence is these logs and objects, not only the
green Lambda banner.

If the source count is 100 or fewer and the first run created only one page,
start a fresh batch ID such as `pilot-2024-01-pages-v1` with a page size below
the measured count so the pagination test creates at least two pages.

## 6. Create and run the Glue ETL pilot

1. In S3 open `scripts/etl/` and upload `etl/usgs_etl.py`.
2. Open **Services → AWS Glue → ETL jobs → Script editor**.
3. Choose **Spark script editor → Create a new script**.
4. Paste `etl/usgs_etl.py` into the editor.
5. Open **Job details** and set:
   - Name: `ds4300-usgs-etl`
   - IAM role: an existing compatible lab-provided role
   - Glue version: **Glue 5.0**
   - Language: **Python 3**
   - Worker type: **G.1X**
   - Number of workers: **2**
   - Job timeout: **10 minutes**
   - Maximum concurrency: **1**
6. Do not create a role. If no existing compatible role appears, stop and
   capture the restriction.
7. Under **Advanced properties → Job parameters**, add:

```text
--BUCKET                 REPLACE_WITH_BUCKET
--BATCH_ID               pilot-2024-01-v1
--RUN_ID                 pilot-glue-001
--MARKER_KEYS_JSON       ["control/batch_id=pilot-2024-01-v1/window=2024-01/complete.json"]
```

8. Press **Save**, then **Run**.
9. Open **Runs** and wait for this job run to show **Succeeded**.
10. Open its logs and capture `etl_counts` and `etl_succeeded`, including input,
    rejects, superseded duplicates, output rows, job run ID, and duration.
11. In S3 verify:

```text
curated/run_id=pilot-glue-001/event_year=2024/event_month=1/
control/batch_id=pilot-2024-01-v1/run_id=pilot-glue-001/etl-audit.json
```

Worked when: the run is Succeeded, Parquet objects exist, and the audit satisfies
`input_rows = rejected_rows + superseded_rows + output_rows`. Extend the timeout
only if observed runtime requires it.

## 7. Create the catalog database and crawler

1. Open **Glue → Data Catalog → Databases → Add database**.
2. Name it `ds4300_usgs` and create it.
3. Open **Glue → Data Catalog → Crawlers → Create crawler**.
4. Name it `ds4300-usgs-curated-crawler`.
5. Add an **S3** data source pointing at the successful current snapshot only:

```text
s3://REPLACE_WITH_BUCKET/curated/run_id=pilot-glue-001/
```

6. Select an existing compatible Glue role. Do not create a role.
7. Target database: `ds4300_usgs`.
8. Frequency: **On demand**.
9. Create the crawler, press **Run crawler**, and wait for **Succeeded**.
10. Open **Tables** in `ds4300_usgs`. Record the actual generated table name,
    schema, partition keys, and S3 location. Do not guess its name.

Worked when: the latest crawl is Succeeded and the table location is exactly the
successful `run_id` prefix with `event_year` and `event_month` partitions.

## 8. Configure Athena and run pilot queries

1. Open **Services → Athena → Query editor**.
2. Select data source `AwsDataCatalog` and database `ds4300_usgs`.
3. Open **Settings → Manage**.
4. Set the query result location to:
   `s3://REPLACE_WITH_BUCKET/query-results/`, then save.
5. Open `sql/00_reconciliation.sql`. Replace `<CURATED_TABLE>` with the table
   recorded from the crawler and replace its four `<GLUE_...>` values with
   `input_rows`, `rejected_rows`, `superseded_rows`, and `output_rows` from the
   pilot audit JSON. Run it.
6. Confirm `glue_equation_delta = 0`, `row_delta = 0`, and
   `reconciled = true`.
7. Replace `<CURATED_TABLE>` in each analysis SQL file and run them.
8. Record each Athena query execution ID and **Data scanned** value.
9. Download the results with these names:

```text
annual_magnitude_mix.csv
geographic_heatmap_5deg.csv
```

Worked when: reconciliation is exact and both aggregate queries return rows.

## 9. Create the Step Functions Standard workflow

Use a new run ID so Glue does not overwrite the manual pilot snapshot.

1. In the Glue crawler choose **Actions → Edit**.
2. Change its S3 target to the not-yet-created workflow run prefix:
   `s3://REPLACE_WITH_BUCKET/curated/run_id=pilot-workflow-001/`.
3. Save. Do not run it yet; the workflow runs it after Glue.
4. Open **Services → Step Functions → State machines → Create state machine**.
5. Choose **Write your workflow in code** and type **Standard**.
6. Copy `workflow/state_machine.asl.json` into the definition editor.
7. Replace `${LambdaFunctionArn}` with the ARN shown on the Lambda page.
8. Replace `${GlueJobName}` with `ds4300-usgs-etl`.
9. Replace `${CrawlerName}` with `ds4300-usgs-curated-crawler`.
10. Press **Next**. State machine name: `ds4300-usgs-pipeline`.
11. Under permissions choose an **existing compatible role**. Never select
    “create new role.” If the console cannot use an existing role or execution
    fails for access, capture the exact error and use the fallback in step 12.
12. Create the state machine.
13. Press **Start execution** and paste `config/pilot-2024-01.json` after
    replacing its bucket and changing `run_id` to `pilot-workflow-001`.
14. Start the execution.
15. Verify the graph first checks the crawler's single S3 target, then follows
    `IngestWindows → RunGlueETL → StartCrawler → WaitForCrawler/GetCrawler`,
    checks that this execution produced a newer successful crawl, and reaches
    `PipelineSucceeded`. Polling is bounded to about ten minutes.
16. Confirm the Lambda window reports `REPLAYED`, the Glue run is Succeeded, the
    crawler's current run is Succeeded, and the new curated prefix exists.

Worked when: the Standard execution reaches `PipelineSucceeded`, its crawler
target check passed, and all linked service IDs and objects refer to the same
batch/run.

## 10. Smallest fallback if Step Functions is blocked

Only use this if the lab's existing role cannot run the state machine:

1. Invoke each monthly Lambda payload manually or with a team-authored AWS SDK/
   CLI runner.
2. Wait for every completion marker and verify it.
3. Start one Glue job with the exact marker-key JSON list and wait for
   **Succeeded**.
4. Point the crawler at that successful run prefix, run it, and wait.
5. Record the role error and make the final architecture diagram show the
   runner actually used.

Do not redesign the pipeline or create a role.

If the crawler alone is blocked, create the Parquet table and its
`event_year`/`event_month` partitions explicitly in Athena, record the
restriction, and make the final diagram match.

## 11. Run the proposed 2015–2024 backfill

Do this only after the pilot, replay, ETL, crawler, Athena, and workflow checks.

1. Locally generate the 120 monthly windows:

```bash
python3 scripts/generate_batch.py \
  --bucket REPLACE_WITH_BUCKET \
  --batch-id backfill-2015-2024-v1 \
  --run-id backfill-2015-2024-run-001 \
  --output config/backfill-2015-2024.local.json
```

2. In the crawler edit its target to:
   `s3://REPLACE_WITH_BUCKET/curated/run_id=backfill-2015-2024-run-001/`.
3. Start the state machine with the generated JSON.
4. Watch the remaining Learner Lab session time. The workflow concurrency must
   remain `1`.
5. After success, rerun the crawler/table and Athena steps against this final
   snapshot.
6. Inspect Parquet file counts and sizes per partition before deciding whether
   monthly partitions are too small. Record evidence before changing to
   year-only partitioning.

Worked when: all 120 windows have committed markers, one Glue run processes
multiple page objects, Athena reconciles exactly, and both final exports cover
the actual successful years.

## 12. Render charts locally

1. Copy the two Athena downloads into `viz/data/`.
2. Create and activate the local environment:

```bash
uv venv .venv
source .venv/bin/activate
uv pip install -r viz/requirements.txt
```

3. Run:

```bash
python viz/render_charts.py \
  --magnitude-csv viz/data/annual_magnitude_mix.csv \
  --heatmap-csv viz/data/geographic_heatmap_5deg.csv
```

Worked when: `viz/output/annual_magnitude_mix.png` and
`viz/output/geographic_heatmap_5deg.png` exist at 300 DPI. Caption each with the
actual years, M4.5 threshold, filters, and one observation. State that geographic
counts reflect catalog detection coverage and unequal physical cell area.

## 13. Capture evidence and end the lab

Capture and caption:

1. Lambda/CloudWatch batch and request IDs, offsets, page/total counts, committed
   marker, and replay. Label any simulated retry.
2. S3 raw pages, marker, curated partitions, audit, object sizes, and file counts.
3. Step Functions stage order and execution ID.
4. Glue Succeeded run ID, duration, input/reject/duplicate/output counts.
5. Crawler Succeeded run, Catalog schema, partitions, and table location.
6. Athena query IDs, result rows, reconciliation, and bytes scanned.
7. Both CSV exports and both final charts.
8. Actual Cost Explorer or Learner Lab budget data if available; label estimates
   separately.

Keep credentials out of screenshots and the repository. When finished, return
to AWS Academy Learner Lab and press **End Lab** so no service keeps consuming
the limited session or credit.
