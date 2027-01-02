from datetime import date
from unittest.mock import Mock
import pytest
from sqlserver_to_s3 import incremental_pipeline as p
from sqlserver_to_s3.watermark import PendingDay

DAY = date(2024, 1, 1)


@pytest.fixture
def args(monkeypatch):
    store, s3, glue, client = Mock(), Mock(), Mock(), Mock()
    store.next_day.return_value = PendingDay(DAY, None)
    glue.get_crawler.return_value = dict(Crawler={})
    glue.get_table.return_value = dict(Table=dict(
        StorageDescriptor=dict(Location="s3://bucket/" + p.loader.ROOT),
        PartitionKeys=[dict(Name="datekey", Type="string")]))
    monkeypatch.setattr(p.loader, "inspect_day", Mock(return_value=True))
    monkeypatch.setattr(p.crawler, "check", Mock())
    monkeypatch.setattr(p.crawler, "registered", Mock(return_value=True))
    monkeypatch.setattr(p.crawler, "wait", Mock())
    monkeypatch.setattr(p, "load_and_check", Mock(return_value={
        "SQL": dict(rows=145054, batch=17), "S3": dict(rows=145054)}))
    monkeypatch.setattr(p.athena, "reconcile", Mock(return_value=dict(total_records="145054")))
    return store, dict(aws=dict(bucket_name="bucket")), s3, glue, client


def test_preview(args):
    p.execute(*args)
    p.load_and_check.assert_not_called()
    args[2].put_object.assert_not_called()
    args[3].start_crawler.assert_not_called()
    p.athena.reconcile.assert_not_called()
    args[0].commit_success.assert_not_called()


def test_complete(args):
    args[0].next_day.return_value = None
    p.execute(*args, run=True)
    p.loader.inspect_day.assert_not_called()


def test_guard(args):
    with pytest.raises(ValueError):
        p.execute(*args, run=True, guard=date(2024, 1, 2))
    p.load_and_check.assert_not_called()


def test_existing(args):
    p.execute(*args, run=True, guard=DAY)
    args[3].start_crawler.assert_not_called()
    p.athena.reconcile.assert_called_once_with(args[4], "bucket", DAY, 17, rows=145054, run=True)
    args[0].commit_success.assert_called_once_with(PendingDay(DAY, None), snapshot_date=DAY,
        batch_id=17, source_count=145054, parquet_count=145054, athena_count=145054,
        crawler_succeeded=True)


def test_new(args):
    p.loader.inspect_day.side_effect = [False, True]
    p.crawler.registered.side_effect = [False, False, True]
    p.execute(*args, run=True)
    args[3].start_crawler.assert_called_once()
    p.crawler.wait.assert_called_once()
    args[0].commit_success.assert_called_once()


@pytest.mark.parametrize("stage", ["load", "file", "crawl", "partition", "athena"])
def test_failure(args, stage):
    if stage == "load":
        p.load_and_check.side_effect = RuntimeError()
    if stage == "file":
        p.loader.inspect_day.side_effect = [True, False]
    if stage in ("crawl", "partition"):
        p.crawler.registered.return_value = False
    if stage == "crawl":
        p.crawler.wait.side_effect = RuntimeError()
    if stage == "athena":
        p.athena.reconcile.side_effect = RuntimeError()
    with pytest.raises(RuntimeError):
        p.execute(*args, run=True)
    args[0].commit_success.assert_not_called()


def test_conflict(args):
    args[0].commit_success.side_effect = ValueError("stale")
    with pytest.raises(ValueError, match="stale"):
        p.execute(*args, run=True)
    args[0].commit_success.assert_called_once()
