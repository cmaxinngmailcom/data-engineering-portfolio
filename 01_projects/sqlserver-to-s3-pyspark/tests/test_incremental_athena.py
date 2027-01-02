from datetime import date
from unittest.mock import Mock
import pytest
from sqlserver_to_s3 import incremental_athena as m

DAY = date(2024, 1, 1)
TARGET = m.expected(DAY, 145054, 1)


def response():
    def row(items):
        return dict(Data=[dict(VarCharValue=str(i)) for i in items])
    return dict(ResultSet=dict(Rows=[row(TARGET), row(
        [20240101, 145054, 145054, 145054, 145054, 0, 0, 1, 1, 1, 0, 0, 0])]))


@pytest.mark.parametrize("field", TARGET)
def test_mismatch(field):
    result = response()
    result["ResultSet"]["Rows"][1]["Data"][list(TARGET).index(field)] = dict(VarCharValue="999")
    with pytest.raises(ValueError, match=field):
        m.verify(result, TARGET)


def test_no_partition():
    result = response()
    result["ResultSet"]["Rows"].pop()
    with pytest.raises(ValueError):
        m.verify(result, TARGET)


def test_preview(capsys):
    client = Mock()
    m.reconcile(client, "bucket", date(2024, 2, 29), 60)
    sql = capsys.readouterr().out
    assert "WHERE datekey = '20240229'" in sql and "DATE '2024-02-29'" in sql
    assert not client.mock_calls


def state(value):
    return dict(QueryExecution=dict(Status=dict(State=value)))


def test_success(monkeypatch):
    client = Mock()
    client.start_query_execution.return_value = dict(QueryExecutionId="abc")
    client.get_query_execution.side_effect = list(map(state, ["QUEUED", "RUNNING", "SUCCEEDED"]))
    client.get_query_results.return_value = response()
    monkeypatch.setattr(m.time, "sleep", lambda _: None)
    assert m.reconcile(client, "bucket", DAY, 1, run=True)["total_records"] == "145054"
    args = client.start_query_execution.call_args.kwargs
    assert args["WorkGroup"] == "primary"
    assert args["ResultConfiguration"]["OutputLocation"] == (
        "s3://bucket/athena-query-results/sqlserver-to-s3-pyspark/incremental/")
    client.get_query_results.assert_called_once_with(QueryExecutionId="abc")


@pytest.mark.parametrize("status", ["FAILED", "CANCELLED"])
def test_failure(status):
    client = Mock()
    client.get_query_execution.return_value = state(status)
    with pytest.raises(RuntimeError, match=status):
        m.wait(client, "abc", 30)


def test_timeout():
    client = Mock()
    with pytest.raises(TimeoutError):
        m.wait(client, "abc", 0)
    client.stop_query_execution.assert_called_once_with(QueryExecutionId="abc")
