from datetime import date, timedelta
from io import BytesIO
import json
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml
from botocore.exceptions import ClientError

from sqlserver_to_s3.watermark import PendingDay, WatermarkStore


def error(code):
    return ClientError({"Error": {"Code": code, "Message": code}}, "GetObject")


@pytest.fixture
def store():
    settings = yaml.safe_load((Path(__file__).parents[1] / "configs/phase3.yaml")
                              .read_text(encoding="utf-8"))["watermark"]
    client = Mock()
    client.get_object.side_effect = error("NoSuchKey")
    return WatermarkStore(client, "offline-test", settings)


def finish(store, pending, **changes):
    values = dict(snapshot_date=pending.day, batch_id=1, source_count=145054,
                  parquet_count=145054, athena_count=145054, crawler_succeeded=True)
    store.commit_success(pending, **(values | changes))


def saved(store, body):
    store.client.get_object.side_effect = lambda **kw: dict(Body=BytesIO(body), ETag='"v1"')


def test_first_day_and_retry(store):
    pending = store.next_day()
    assert pending == PendingDay(date(2024, 1, 1), None)
    assert store.next_day() == pending
    store.client.put_object.assert_not_called()
    finish(store, pending)
    args = store.client.put_object.call_args.kwargs
    assert args["IfNoneMatch"] == "*"
    assert json.loads(args["Body"])["last_successful_datekey"] == "20240101"
    saved(store, args["Body"])
    with pytest.raises(ValueError):
        finish(store, pending)
    second = store.next_day()
    assert second.day == date(2024, 1, 2)
    finish(store, second, batch_id=2)
    assert store.client.put_object.call_args.kwargs["IfMatch"] == '"v1"'


@pytest.mark.parametrize("changes", [
    dict(snapshot_date=date(2024, 1, 2)), dict(crawler_succeeded=False),
    dict(parquet_count=1), dict(athena_count=0), dict(source_count=0),
    dict(batch_id=None),
])
def test_failure_never_writes(store, changes):
    with pytest.raises(ValueError):
        finish(store, store.next_day(), **changes)
    store.client.put_object.assert_not_called()


@pytest.mark.parametrize("code", ["AccessDenied", "NoSuchBucket", "SlowDown"])
def test_read_errors(store, code):
    store.client.get_object.side_effect = error(code)
    with pytest.raises(ClientError):
        store.next_day()


@pytest.mark.parametrize("body", [b"{", b"{}", b'{"status":"FAILED"}'])
def test_invalid_json_or_schema(store, body):
    saved(store, body)
    with pytest.raises(ValueError):
        store.next_day()


def test_all_days(store):
    for i in range(70):
        pending = store.next_day()
        assert pending.day == date(2024, 1, 1) + timedelta(days=i)
        finish(store, pending, batch_id=i + 1)
        saved(store, store.client.put_object.call_args.kwargs["Body"])
    assert store.next_day() is None


def test_write_conflict(store):
    store.client.put_object.side_effect = error("PreconditionFailed")
    with pytest.raises(ClientError):
        finish(store, store.next_day())
