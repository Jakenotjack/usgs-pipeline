"""AWS Glue 5.0 Spark job for committed USGS GeoJSON pages.

Required job arguments:
--BUCKET, --BATCH_ID, --RUN_ID, --MARKER_KEYS_JSON
"""

import json
import logging
import sys
from datetime import datetime, timezone

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

logging.basicConfig(level=logging.INFO)
LOGGER = logging.getLogger("ds4300-usgs-etl")


def log_event(event, **fields):
    LOGGER.info(json.dumps({"event": event, **fields}, sort_keys=True, default=str))


def load_committed_inputs(s3, bucket, marker_keys, expected_batch_id):
    page_keys = []
    marker_rows = 0
    for marker_key in marker_keys:
        expected_marker_prefix = f"control/batch_id={expected_batch_id}/window="
        if (
            not isinstance(marker_key, str)
            or not marker_key.startswith(expected_marker_prefix)
            or not marker_key.endswith("/complete.json")
        ):
            raise RuntimeError(f"Marker key is outside the committed prefix: {marker_key}")
        response = s3.get_object(Bucket=bucket, Key=marker_key)
        marker = json.loads(response["Body"].read())
        if marker.get("schema_version") != "1.0":
            raise RuntimeError(f"Unsupported marker schema: {marker_key}")
        if marker.get("status") != "COMPLETE":
            raise RuntimeError(f"Marker is not COMPLETE: {marker_key}")
        if marker.get("batch_id") != expected_batch_id:
            raise RuntimeError(f"Marker batch_id does not match job input: {marker_key}")
        expected_marker_key = (
            f"control/batch_id={expected_batch_id}/"
            f"window={marker.get('window_id')}/complete.json"
        )
        if marker_key != expected_marker_key:
            raise RuntimeError(f"Marker key does not match marker identity: {marker_key}")
        keys = marker.get("page_keys")
        pages = marker.get("pages")
        if not isinstance(keys, list) or not isinstance(pages, list):
            raise RuntimeError(f"Marker page_keys is invalid: {marker_key}")
        if (
            any(not isinstance(page, dict) for page in pages)
            or len(keys) != len(pages)
            or keys != [page.get("key") for page in pages]
        ):
            raise RuntimeError(f"Marker page records do not align with keys: {marker_key}")
        raw_prefix = (
            f"raw/batch_id={expected_batch_id}/window={marker['window_id']}/"
            f"attempt_id={marker.get('attempt_id')}/"
        )
        if any(not isinstance(key, str) or not key.startswith(raw_prefix) for key in keys):
            raise RuntimeError(f"Marker references a page outside its attempt: {marker_key}")
        retrieved_count = marker.get("retrieved_count")
        if (
            not isinstance(retrieved_count, int)
            or retrieved_count < 0
            or marker.get("source_count") != retrieved_count
            or marker.get("unique_event_ids") != retrieved_count
            or retrieved_count != sum(page.get("row_count", -1) for page in pages)
        ):
            raise RuntimeError(f"Marker page row counts do not reconcile: {marker_key}")
        marker_rows += retrieved_count
        page_keys.extend(keys)
    if len(page_keys) != len(set(page_keys)):
        raise RuntimeError("The committed marker list contains duplicate page keys")
    return page_keys, marker_rows


args = getResolvedOptions(
    sys.argv, ["BUCKET", "BATCH_ID", "RUN_ID", "MARKER_KEYS_JSON"]
)
bucket = args["BUCKET"]
batch_id = args["BATCH_ID"]
run_id = args["RUN_ID"]
marker_keys = json.loads(args["MARKER_KEYS_JSON"])
if not isinstance(marker_keys, list) or not marker_keys:
    raise ValueError("MARKER_KEYS_JSON must be a non-empty JSON array")

s3 = boto3.client("s3")
page_keys, marker_retrieved_rows = load_committed_inputs(
    s3, bucket, marker_keys, batch_id
)
if not page_keys and marker_retrieved_rows:
    raise RuntimeError("Markers report rows but contain no page keys")

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

properties_schema = StructType(
    [
        StructField("mag", DoubleType(), True),
        StructField("place", StringType(), True),
        StructField("time", LongType(), True),
        StructField("updated", LongType(), True),
        StructField("tz", LongType(), True),
        StructField("url", StringType(), True),
        StructField("detail", StringType(), True),
        StructField("felt", LongType(), True),
        StructField("cdi", DoubleType(), True),
        StructField("mmi", DoubleType(), True),
        StructField("alert", StringType(), True),
        StructField("status", StringType(), True),
        StructField("tsunami", LongType(), True),
        StructField("sig", LongType(), True),
        StructField("net", StringType(), True),
        StructField("code", StringType(), True),
        StructField("ids", StringType(), True),
        StructField("sources", StringType(), True),
        StructField("types", StringType(), True),
        StructField("nst", LongType(), True),
        StructField("dmin", DoubleType(), True),
        StructField("rms", DoubleType(), True),
        StructField("gap", DoubleType(), True),
        StructField("magType", StringType(), True),
        StructField("type", StringType(), True),
        StructField("title", StringType(), True),
    ]
)
feature_schema = StructType(
    [
        StructField("type", StringType(), True),
        StructField("properties", properties_schema, True),
        StructField(
            "geometry",
            StructType(
                [
                    StructField("type", StringType(), True),
                    StructField("coordinates", ArrayType(DoubleType(), True), True),
                ]
            ),
            True,
        ),
        StructField("id", StringType(), True),
    ]
)
root_schema = StructType(
    [
        StructField("type", StringType(), True),
        StructField("features", ArrayType(feature_schema, True), True),
    ]
)

page_uris = [f"s3://{bucket}/{key}" for key in page_keys]
if page_uris:
    roots = (
        spark.read.option("multiLine", "true")
        .schema(root_schema)
        .json(page_uris)
        .withColumn("source_key", F.input_file_name())
    )
    exploded = roots.select(
        "source_key", F.explode_outer("features").alias("feature")
    ).filter(F.col("feature").isNotNull())
else:
    exploded = spark.createDataFrame(
        [],
        StructType(
            [
                StructField("source_key", StringType(), True),
                StructField("feature", feature_schema, True),
            ]
        ),
    )

flat = exploded.select(
    F.col("feature.id").alias("event_id"),
    F.col("feature.properties.time").alias("origin_ms"),
    F.col("feature.properties.updated").alias("updated_ms"),
    F.col("feature.properties.mag").alias("magnitude"),
    F.col("feature.properties.magType").alias("magnitude_type"),
    F.col("feature.properties.place").alias("place"),
    F.col("feature.properties.status").alias("status"),
    F.col("feature.properties.tsunami").alias("tsunami"),
    F.col("feature.properties.sig").alias("significance"),
    F.col("feature.properties.net").alias("network"),
    F.col("feature.properties.code").alias("source_code"),
    F.col("feature.geometry.type").alias("geometry_type"),
    F.col("feature.geometry.coordinates").getItem(0).alias("longitude"),
    F.col("feature.geometry.coordinates").getItem(1).alias("latitude"),
    F.col("feature.geometry.coordinates").getItem(2).alias("depth_km"),
    F.col("source_key"),
)

invalid_reason = (
    F.when(
        F.col("event_id").isNull() | (F.length(F.trim("event_id")) == 0),
        F.lit("missing_event_id"),
    )
    .when(F.col("origin_ms").isNull(), F.lit("missing_origin_time"))
    .when(F.col("updated_ms").isNull(), F.lit("missing_updated_time"))
    .when(F.col("geometry_type") != "Point", F.lit("invalid_geometry_type"))
    .when(F.col("longitude").isNull(), F.lit("missing_longitude"))
    .when(F.col("latitude").isNull(), F.lit("missing_latitude"))
    .when(F.isnan("longitude"), F.lit("longitude_not_finite"))
    .when(F.isnan("latitude"), F.lit("latitude_not_finite"))
    .when(
        (F.col("longitude") < -180.0) | (F.col("longitude") > 180.0),
        F.lit("longitude_out_of_range"),
    )
    .when(
        (F.col("latitude") < -90.0) | (F.col("latitude") > 90.0),
        F.lit("latitude_out_of_range"),
    )
)
classified = (
    flat.withColumn(
        "magnitude",
        F.when(F.isnan("magnitude"), F.lit(None).cast("double")).otherwise(
            F.col("magnitude")
        ),
    )
    .withColumn(
        "depth_km",
        F.when(F.isnan("depth_km"), F.lit(None).cast("double")).otherwise(
            F.col("depth_km")
        ),
    )
    .withColumn("reject_reason", invalid_reason)
    .withColumn("event_time", F.expr("timestamp_millis(origin_ms)"))
    .withColumn("updated_time", F.expr("timestamp_millis(updated_ms)"))
)

exploded_input_rows = classified.count()
if exploded_input_rows != marker_retrieved_rows:
    raise RuntimeError(
        "Input reconciliation failed: "
        f"marker_rows={marker_retrieved_rows}, exploded_rows={exploded_input_rows}"
    )

rejects = classified.filter(F.col("reject_reason").isNotNull()).cache()
accepted = classified.filter(F.col("reject_reason").isNull()).cache()
rejected_rows = rejects.count()
accepted_rows = accepted.count()

rank_window = Window.partitionBy("event_id").orderBy(
    F.col("updated_ms").desc(),
    F.col("origin_ms").desc(),
    F.col("source_key").desc(),
)
ranked = accepted.withColumn("_rank", F.row_number().over(rank_window))
output = (
    ranked.filter(F.col("_rank") == 1)
    .drop("_rank", "reject_reason", "geometry_type")
    .withColumn("event_year", F.year("event_time"))
    .withColumn("event_month", F.month("event_time"))
)
output_rows = output.count()
superseded_rows = accepted_rows - output_rows

if exploded_input_rows != rejected_rows + superseded_rows + output_rows:
    raise RuntimeError("ETL reconciliation equation failed")

reject_examples = [
    row.asDict(recursive=True)
    for row in rejects.select("event_id", "reject_reason", "source_key").limit(20).collect()
]
log_event(
    "etl_counts",
    batch_id=batch_id,
    run_id=run_id,
    marker_rows=marker_retrieved_rows,
    input_rows=exploded_input_rows,
    rejected_rows=rejected_rows,
    superseded_rows=superseded_rows,
    output_rows=output_rows,
    reject_examples=reject_examples,
)

curated_uri = f"s3://{bucket}/curated/run_id={run_id}/"
(
    output.repartition("event_year", "event_month")
    .write.mode("errorifexists")
    .option("compression", "snappy")
    .partitionBy("event_year", "event_month")
    .parquet(curated_uri)
)

audit = {
    "schema_version": "1.0",
    "status": "SUCCEEDED",
    "batch_id": batch_id,
    "run_id": run_id,
    "marker_keys": marker_keys,
    "page_count": len(page_keys),
    "marker_retrieved_rows": marker_retrieved_rows,
    "input_rows": exploded_input_rows,
    "rejected_rows": rejected_rows,
    "superseded_rows": superseded_rows,
    "output_rows": output_rows,
    "curated_uri": curated_uri,
    "completed_at": datetime.now(timezone.utc).isoformat(),
}
audit_key = (
    f"control/batch_id={batch_id}/run_id={run_id}/etl-audit.json"
)


def prevent_audit_overwrite(model, params, **kwargs):
    """Inject the conditional header for Glue runtimes with older botocore models."""
    params.setdefault("headers", {})["If-None-Match"] = "*"


s3.meta.events.register("before-call.s3.PutObject", prevent_audit_overwrite)
s3.put_object(
    Bucket=bucket,
    Key=audit_key,
    Body=json.dumps(audit, indent=2, sort_keys=True).encode(),
    ContentType="application/json",
    ServerSideEncryption="AES256",
)
log_event("etl_succeeded", audit_key=audit_key, **audit)
