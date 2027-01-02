from datetime import date
from unittest.mock import Mock
import pytest
from sqlserver_to_s3 import incremental_crawler as m

ROOT = "s3://bucket/" + m.ROOT
DAY = date(2024, 1, 1)


class Missing(Exception):
    pass


def partition(path=ROOT + "datekey=20240101/"):
    return dict(Partition=dict(Values=["20240101"], StorageDescriptor=dict(Location=path)))


@pytest.fixture
def clients(monkeypatch):
    g, s = Mock(), Mock()
    g.exceptions.EntityNotFoundException = Missing
    g.get_crawler.return_value = dict(Crawler=dict(
        Role="AWSGlueServiceRole-AthletesCrawler", State="READY",
        Targets=dict(CatalogTargets=[dict(DatabaseName=m.DB, Tables=[m.TABLE])]),
        RecrawlPolicy=dict(RecrawlBehavior="CRAWL_EVERYTHING"),
        SchemaChangePolicy=dict(UpdateBehavior="LOG", DeleteBehavior="LOG"),
        Configuration='{"CrawlerOutput":{"Partitions":{"AddOrUpdateBehavior":"InheritFromTable"}}}'))
    g.get_table.return_value = dict(Table=dict(StorageDescriptor=dict(Location=ROOT),
        PartitionKeys=[dict(Name="datekey", Type="string")]))
    s.list_objects_v2.return_value = dict(Contents=[dict(
        Key=m.ROOT + "datekey=20240101/athletes.snappy.parquet")])
    g.get_partition.side_effect = [Missing(), partition()]
    monkeypatch.setattr(m.subprocess, "run", Mock())
    return g, s, "bucket", DAY


def test_preview(clients):
    assert m.execute(*clients) == "PREVIEW ONLY"
    clients[0].start_crawler.assert_not_called()
    m.subprocess.run.assert_not_called()


def test_live(clients, monkeypatch):
    monkeypatch.setattr(m, "wait", Mock())
    assert "verified" in m.execute(*clients, run=True)
    clients[0].start_crawler.assert_called_once_with(Name=m.NAME)
    m.wait.assert_called_once_with(clients[0], None)


def test_failed_validation(clients):
    m.subprocess.run.side_effect = RuntimeError()
    with pytest.raises(RuntimeError):
        m.execute(*clients, run=True)
    clients[0].start_crawler.assert_not_called()


def test_skip(clients):
    clients[0].get_partition.side_effect = [partition()]
    assert "SKIPPED" in m.execute(*clients, run=True)
    clients[0].start_crawler.assert_not_called()


def test_wrong_path(clients):
    clients[0].get_partition.side_effect = [partition("s3://wrong/")]
    with pytest.raises(ValueError):
        m.execute(*clients, run=True)


def test_target(clients):
    clients[0].get_crawler.return_value["Crawler"]["Targets"] = {}
    with pytest.raises(ValueError):
        m.execute(*clients, run=True)


def result(start, status="SUCCEEDED", state="READY"):
    return dict(Crawler=dict(State=state, LastCrawl=dict(StartTime=start, Status=status)))


def test_stale_success(clients):
    g = clients[0]
    g.get_crawler.side_effect = [result(1), result(2, state="RUNNING"), result(2)]
    m.wait(g, 1, interval=0)
    assert g.get_crawler.call_count == 3


@pytest.mark.parametrize("status", ["FAILED", "CANCELLED"])
def test_failed(clients, status):
    clients[0].get_crawler.return_value = result(2, status)
    with pytest.raises(RuntimeError):
        m.wait(clients[0], 1)


def test_timeout(clients):
    with pytest.raises(TimeoutError):
        m.wait(clients[0], None, timeout=0)
