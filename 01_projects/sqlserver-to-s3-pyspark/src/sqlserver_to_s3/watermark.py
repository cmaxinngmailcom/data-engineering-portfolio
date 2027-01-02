"""Daily snapshot checkpoints. The caller supplies an S3 client and validated results."""
import json
from contextlib import closing
from dataclasses import dataclass
from datetime import date, timedelta

from botocore.exceptions import ClientError


@dataclass(frozen=True)
class PendingDay:
    day: date
    etag: str | None


class WatermarkStore:
    def __init__(self, client, bucket, settings):
        self.client = client
        self.location = dict(Bucket=bucket, Key=settings["key"])
        self.identity = {k: settings[k] for k in ("pipeline_name", "source_table")}
        self.start = date.fromisoformat(settings["start_date"])
        self.end = date.fromisoformat(settings["end_date"])
        if self.start > self.end:
            raise ValueError("Invalid snapshot range")

    def _record(self, day, batch_id, count):
        if not self.start <= day <= self.end:
            raise ValueError("Snapshot outside configured range")
        if type(batch_id) is not int or type(count) is not int or count <= 0:
            raise ValueError("Expected integer batch ID and positive row count")
        return dict(self.identity, status="SUCCESS",
                    last_successful_load_date=day.isoformat(),
                    last_successful_datekey=day.strftime("%Y%m%d"),
                    last_successful_batch_id=batch_id, records_processed=count)

    def next_day(self) -> PendingDay | None:
        """Plan one calendar day. Only a missing key starts a new run."""
        try:
            result = self.client.get_object(**self.location)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "NoSuchKey":
                return PendingDay(self.start, None)
            raise
        with closing(result["Body"]) as stream:
            record = json.load(stream)
        try:
            day = date.fromisoformat(record["last_successful_load_date"])
            expected = self._record(day, record["last_successful_batch_id"],
                                    record["records_processed"])
            if record != expected or not result["ETag"]:
                raise ValueError
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("Invalid or unrelated watermark") from exc
        if day == self.end:
            return None
        return PendingDay(day + timedelta(days=1), result["ETag"])

    def commit_success(self, pending, *, snapshot_date, batch_id, source_count,
                       parquet_count, athena_count, crawler_succeeded):
        """Call after independent checks, including date, uniqueness and catalog checks."""
        record = self._record(snapshot_date, batch_id, source_count)
        if (crawler_succeeded is not True or snapshot_date != pending.day
                or any(type(n) is not int or n != source_count
                       for n in (parquet_count, athena_count))):
            raise ValueError("Snapshot validation failed")
        if self.next_day() != pending:
            raise ValueError("Stale or out-of-sequence snapshot")
        condition = ({"IfNoneMatch": "*"} if pending.etag is None
                     else {"IfMatch": pending.etag})
        self.client.put_object(**self.location, **condition,
                               ContentType="application/json",
                               Body=json.dumps(record).encode("utf-8"))
