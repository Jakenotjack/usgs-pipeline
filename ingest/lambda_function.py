"""AWS Lambda ingestion for monthly USGS earthquake windows.

Uses only the Python standard library plus boto3 supplied by Lambda.
Handler: lambda_function.lambda_handler
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
import random
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

LOGGER = logging.getLogger()
LOGGER.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

BASE_URL = os.environ.get(
    "USGS_BASE_URL", "https://earthquake.usgs.gov/fdsnws/event/1"
).rstrip("/")
RAW_PREFIX = os.environ.get("RAW_PREFIX", "raw").strip("/")
CONTROL_PREFIX = os.environ.get("CONTROL_PREFIX", "control").strip("/")
HTTP_TIMEOUT = float(os.environ.get("HTTP_TIMEOUT_SECONDS", "30"))
PACING_SECONDS = float(os.environ.get("REQUEST_PACING_SECONDS", "0.25"))
MAX_ATTEMPTS = int(os.environ.get("MAX_HTTP_ATTEMPTS", "5"))
BACKOFF_BASE = float(os.environ.get("BACKOFF_BASE_SECONDS", "1"))
BACKOFF_MAX = float(os.environ.get("BACKOFF_MAX_SECONDS", "16"))
MAX_QUERY_RESULTS = int(os.environ.get("MAX_QUERY_RESULTS", "20000"))

ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
RETRYABLE_STATUS = {429, 500, 502, 503, 504}
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _log(event: str, **fields: Any) -> None:
    LOGGER.info(json.dumps({"event": event, **fields}, sort_keys=True, default=str))


def _parse_utc(value: str) -> datetime:
    try:
        if not isinstance(value, str) or not value.endswith("Z"):
            raise ValueError
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"Invalid UTC timestamp: {value!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"Timestamp must be UTC with a Z suffix: {value!r}")
    return parsed.astimezone(timezone.utc)


def _format_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def _to_epoch_ms(value: datetime) -> int:
    delta = value - EPOCH
    return (
        delta.days * 86_400_000
        + delta.seconds * 1_000
        + delta.microseconds // 1_000
    )


def _from_epoch_ms(value: int) -> datetime:
    return EPOCH + timedelta(milliseconds=value)


def _validate_id(name: str, value: Any) -> str:
    if not isinstance(value, str) or not ID_PATTERN.fullmatch(value):
        raise ValueError(
            f"{name} must match [A-Za-z0-9][A-Za-z0-9._-]{{0,63}}"
        )
    return value


def _retry_delay(headers: Any, attempt: int) -> float:
    retry_after = headers.get("Retry-After") if headers else None
    if retry_after:
        try:
            return min(float(retry_after), BACKOFF_MAX)
        except ValueError:
            try:
                date = parsedate_to_datetime(retry_after)
                return min(max(0.0, date.timestamp() - time.time()), BACKOFF_MAX)
            except (TypeError, ValueError):
                pass
    ceiling = min(BACKOFF_MAX, BACKOFF_BASE * (2 ** (attempt - 1)))
    return random.uniform(0, ceiling)


def _http_get(path: str, params: dict[str, Any]) -> bytes:
    url = f"{BASE_URL}/{path}?{urlencode(params)}"
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            request = Request(
                url,
                headers={
                    "Accept": "application/json, text/plain",
                    "User-Agent": "ds4300-usgs-pipeline/1.0",
                },
            )
            with urlopen(request, timeout=HTTP_TIMEOUT) as response:
                body = response.read()
            if PACING_SECONDS > 0:
                time.sleep(PACING_SECONDS)
            return body
        except HTTPError as exc:
            if exc.code not in RETRYABLE_STATUS or attempt == MAX_ATTEMPTS:
                raise RuntimeError(
                    f"USGS request failed with HTTP {exc.code}: {url}"
                ) from exc
            delay = _retry_delay(exc.headers, attempt)
            _log(
                "http_retry",
                status=exc.code,
                attempt=attempt,
                max_attempts=MAX_ATTEMPTS,
                delay_seconds=round(delay, 3),
            )
            time.sleep(delay)
        except (URLError, TimeoutError, ConnectionError) as exc:
            if attempt == MAX_ATTEMPTS:
                raise RuntimeError(
                    f"USGS request failed after {MAX_ATTEMPTS} attempts: {url}"
                ) from exc
            delay = _retry_delay(None, attempt)
            _log(
                "http_retry",
                error=type(exc).__name__,
                attempt=attempt,
                max_attempts=MAX_ATTEMPTS,
                delay_seconds=round(delay, 3),
            )
            time.sleep(delay)
    raise AssertionError("unreachable")


def _filters(
    event_type: str, min_magnitude: float, start: datetime, end: datetime
) -> dict[str, Any]:
    return {
        "eventtype": event_type,
        "minmagnitude": min_magnitude,
        "starttime": _format_utc(start),
        "endtime": _format_utc(end),
    }


def _count(
    event_type: str, min_magnitude: float, start: datetime, end: datetime
) -> int:
    body = _http_get("count", _filters(event_type, min_magnitude, start, end))
    try:
        count = int(body.decode("utf-8").strip())
    except (UnicodeDecodeError, ValueError) as exc:
        raise RuntimeError(f"USGS count response was not an integer: {body[:200]!r}") from exc
    if count < 0:
        raise RuntimeError(f"USGS count was negative: {count}")
    _log(
        "source_count",
        start_time=_format_utc(start),
        end_time=_format_utc(end),
        count=count,
    )
    return count


def _split_segments(
    event_type: str,
    min_magnitude: float,
    start: datetime,
    end: datetime,
    known_count: int,
) -> list[tuple[datetime, datetime, int]]:
    if known_count <= MAX_QUERY_RESULTS:
        return [(start, end, known_count)]
    start_ms = _to_epoch_ms(start)
    end_ms = _to_epoch_ms(end)
    if start_ms >= end_ms:
        raise RuntimeError(
            f"A one-millisecond segment exceeds the {MAX_QUERY_RESULTS} result cap"
        )
    midpoint_ms = (start_ms + end_ms) // 2
    left_end = _from_epoch_ms(midpoint_ms)
    right_start = _from_epoch_ms(midpoint_ms + 1)
    left_count = _count(event_type, min_magnitude, start, left_end)
    right_count = _count(event_type, min_magnitude, right_start, end)
    if left_count + right_count != known_count:
        raise RuntimeError(
            "USGS count changed while splitting the window: "
            f"parent={known_count}, children={left_count + right_count}"
        )
    return _split_segments(
        event_type, min_magnitude, start, left_end, left_count
    ) + _split_segments(
        event_type, min_magnitude, right_start, end, right_count
    )


def _query_page(
    event_type: str,
    min_magnitude: float,
    start: datetime,
    end: datetime,
    limit: int,
    offset: int,
) -> tuple[bytes, list[dict[str, Any]]]:
    params = _filters(event_type, min_magnitude, start, end)
    params.update(
        {"format": "geojson", "limit": limit, "offset": offset, "orderby": "time-asc"}
    )
    body = _http_get("query", params)
    try:
        payload = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("USGS query did not return valid JSON") from exc
    if payload.get("type") != "FeatureCollection" or not isinstance(
        payload.get("features"), list
    ):
        raise RuntimeError("USGS query response was not a GeoJSON FeatureCollection")
    return body, payload["features"]


def _request_contract(event: dict[str, Any]) -> dict[str, Any]:
    batch_id = _validate_id("batch_id", event.get("batch_id"))
    window_id = _validate_id("window_id", event.get("window_id"))
    event_type = event.get("event_type", "earthquake")
    if event_type != "earthquake":
        raise ValueError("event_type must be 'earthquake' for this project")
    min_magnitude = float(event.get("min_magnitude", 4.5))
    if min_magnitude != 4.5:
        raise ValueError("min_magnitude must be 4.5 for the documented project scope")
    page_size = int(event.get("page_size", 100))
    if not 1 <= page_size <= MAX_QUERY_RESULTS:
        raise ValueError(f"page_size must be between 1 and {MAX_QUERY_RESULTS}")
    start = _parse_utc(event.get("start_time"))
    end = _parse_utc(event.get("end_time"))
    if start > end:
        raise ValueError("start_time must not be after end_time")
    return {
        "batch_id": batch_id,
        "window_id": window_id,
        "event_type": event_type,
        "min_magnitude": min_magnitude,
        "page_size": page_size,
        "start_time": _format_utc(start),
        "end_time": _format_utc(end),
    }


def _fingerprint(contract: dict[str, Any]) -> str:
    canonical = json.dumps(contract, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).hexdigest()


def _missing_s3_object(exc: Exception) -> bool:
    response = getattr(exc, "response", {})
    code = str(response.get("Error", {}).get("Code", ""))
    return code in {"404", "NoSuchKey", "NotFound"}


def _load_replay(s3: Any, bucket: str, marker_key: str, fingerprint: str) -> dict[str, Any] | None:
    try:
        response = s3.get_object(Bucket=bucket, Key=marker_key)
    except Exception as exc:
        if _missing_s3_object(exc):
            return None
        raise
    marker = json.loads(response["Body"].read())
    if marker.get("status") != "COMPLETE":
        raise RuntimeError(f"Existing marker is not COMPLETE: s3://{bucket}/{marker_key}")
    if marker.get("request_fingerprint") != fingerprint:
        raise RuntimeError(
            "Existing completion marker uses different parameters; use a new batch_id"
        )
    for page_key in marker.get("page_keys", []):
        s3.head_object(Bucket=bucket, Key=page_key)
    _log(
        "window_replayed",
        marker_key=marker_key,
        source_count=marker["source_count"],
        page_count=len(marker.get("page_keys", [])),
    )
    return marker


def _result(marker: dict[str, Any], marker_key: str, status: str) -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "status": status,
        "batch_id": marker["batch_id"],
        "window_id": marker["window_id"],
        "attempt_id": marker["attempt_id"],
        "marker_key": marker_key,
        "source_count": marker["source_count"],
        "retrieved_count": marker["retrieved_count"],
        "page_count": len(marker["page_keys"]),
    }


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Ingest one validated time window and return its committed marker key."""
    import boto3

    bucket = os.environ.get("BUCKET")
    if not bucket:
        raise RuntimeError("Required Lambda environment variable BUCKET is not set")
    request_contract = _request_contract(event)
    fingerprint = _fingerprint(request_contract)
    batch_id = request_contract["batch_id"]
    window_id = request_contract["window_id"]
    marker_key = (
        f"{CONTROL_PREFIX}/batch_id={batch_id}/window={window_id}/complete.json"
    )
    s3 = boto3.client("s3")
    replay = _load_replay(s3, bucket, marker_key, fingerprint)
    if replay:
        return _result(replay, marker_key, "REPLAYED")

    attempt_id = _validate_id(
        "attempt_id",
        getattr(context, "aws_request_id", None) or str(uuid.uuid4()),
    )
    start = _parse_utc(request_contract["start_time"])
    end = _parse_utc(request_contract["end_time"])
    event_type = request_contract["event_type"]
    min_magnitude = request_contract["min_magnitude"]
    page_size = request_contract["page_size"]

    _log(
        "window_started",
        batch_id=batch_id,
        window_id=window_id,
        attempt_id=attempt_id,
        request_fingerprint=fingerprint,
    )
    source_count = _count(event_type, min_magnitude, start, end)
    segments = _split_segments(
        event_type, min_magnitude, start, end, source_count
    )

    page_keys: list[str] = []
    page_records: list[dict[str, Any]] = []
    event_ids: set[str] = set()
    retrieved_count = 0
    page_number = 0

    for segment_number, (segment_start, segment_end, segment_count) in enumerate(
        segments, start=1
    ):
        segment_retrieved = 0
        offset = 1
        while segment_retrieved < segment_count:
            limit = min(page_size, segment_count - segment_retrieved)
            body, features = _query_page(
                event_type,
                min_magnitude,
                segment_start,
                segment_end,
                limit,
                offset,
            )
            if not features:
                raise RuntimeError(
                    f"Unexpected empty page at segment={segment_number}, offset={offset}"
                )
            if len(features) > limit:
                raise RuntimeError(
                    f"USGS returned {len(features)} rows for requested limit {limit}"
                )
            ids = [feature.get("id") for feature in features]
            if any(not isinstance(event_id, str) or not event_id for event_id in ids):
                raise RuntimeError("A USGS feature had a missing or invalid event ID")
            duplicates = event_ids.intersection(ids)
            if duplicates or len(ids) != len(set(ids)):
                raise RuntimeError(
                    f"Duplicate USGS event IDs encountered: {sorted(duplicates)[:5]}"
                )
            event_ids.update(ids)

            page_number += 1
            page_key = (
                f"{RAW_PREFIX}/batch_id={batch_id}/window={window_id}/"
                f"attempt_id={attempt_id}/page-{page_number:06d}.geojson.gz"
            )
            compressed = gzip.compress(body, mtime=0)
            digest = hashlib.sha256(body).hexdigest()
            s3.put_object(
                Bucket=bucket,
                Key=page_key,
                Body=compressed,
                ContentType="application/geo+json",
                ContentEncoding="gzip",
                ServerSideEncryption="AES256",
                Metadata={
                    "sha256-uncompressed": digest,
                    "row-count": str(len(features)),
                },
            )
            page_keys.append(page_key)
            page_records.append(
                {
                    "key": page_key,
                    "segment": segment_number,
                    "offset": offset,
                    "row_count": len(features),
                    "sha256_uncompressed": digest,
                }
            )
            segment_retrieved += len(features)
            retrieved_count += len(features)
            _log(
                "page_stored",
                batch_id=batch_id,
                window_id=window_id,
                segment=segment_number,
                offset=offset,
                page_rows=len(features),
                cumulative_rows=retrieved_count,
                expected_count=source_count,
                s3_key=page_key,
            )
            offset += len(features)
        if segment_retrieved != segment_count:
            raise RuntimeError(
                f"Segment count mismatch: expected={segment_count}, got={segment_retrieved}"
            )

    if retrieved_count != source_count or len(event_ids) != source_count:
        raise RuntimeError(
            "Window validation failed: "
            f"source_count={source_count}, retrieved={retrieved_count}, "
            f"unique_ids={len(event_ids)}"
        )

    marker = {
        "schema_version": "1.0",
        "status": "COMPLETE",
        "batch_id": batch_id,
        "window_id": window_id,
        "attempt_id": attempt_id,
        "request": request_contract,
        "request_fingerprint": fingerprint,
        "source_endpoint": BASE_URL,
        "source_count": source_count,
        "retrieved_count": retrieved_count,
        "unique_event_ids": len(event_ids),
        "segment_count": len(segments),
        "page_keys": page_keys,
        "pages": page_records,
        "created_at": _format_utc(datetime.now(timezone.utc)),
    }
    marker_body = json.dumps(marker, indent=2, sort_keys=True).encode()
    try:
        s3.put_object(
            Bucket=bucket,
            Key=marker_key,
            Body=marker_body,
            ContentType="application/json",
            ServerSideEncryption="AES256",
            IfNoneMatch="*",
        )
    except Exception as exc:
        response = getattr(exc, "response", {})
        status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status != 412:
            raise
        replay = _load_replay(s3, bucket, marker_key, fingerprint)
        if not replay:
            raise
        return _result(replay, marker_key, "REPLAYED")

    _log(
        "window_committed",
        batch_id=batch_id,
        window_id=window_id,
        attempt_id=attempt_id,
        source_count=source_count,
        retrieved_count=retrieved_count,
        first_offset=1 if page_records else None,
        last_offset=page_records[-1]["offset"] if page_records else None,
        page_count=len(page_keys),
        marker_key=marker_key,
    )
    return _result(marker, marker_key, "COMMITTED")
