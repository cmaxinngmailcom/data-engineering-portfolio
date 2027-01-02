from datetime import date
from pathlib import Path
from unittest.mock import Mock
import pytest
from sqlserver_to_s3.incremental_load import daily_key, inspect_day, publish, load_day

DAY = date(2024, 1, 1)


def test_path():
    assert daily_key(DAY) == "sqlserver-to-s3-pyspark/incremental/athletes/datekey=20240101/athletes.snappy.parquet"


def test_invalid():
    with pytest.raises(ValueError):
        daily_key("../processed")


@pytest.mark.parametrize("response", [{"IsTruncated": True}, {"Contents": [{"Key": "other"}]}])
def test_block(response):
    client = Mock()
    client.list_objects_v2.return_value = response
    with pytest.raises(RuntimeError):
        inspect_day(client, "bucket", DAY)


def test_conflict(tmp_path):
    file = tmp_path / "sample"
    file.write_bytes(b"test")
    client = Mock()
    client.put_object.side_effect = RuntimeError("412")
    with pytest.raises(RuntimeError, match="412"):
        publish(client, "bucket", DAY, file)
    client.put_object.assert_called_once()
    assert client.put_object.call_args.kwargs["IfNoneMatch"] == "*"


def test_local_roundtrip():
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[2]").appName("LocalPartitionTest")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        df = spark.sql("""SELECT 1 athlete_id, DATE '2024-01-01' load_date, 1 batch_id,
                       ' Alice ' name, ' A ' born_city, ' B ' born_region,
                       ' C ' born_country, ' D ' NOC""")
        client = Mock()
        objects = {}

        def upload(**kw):
            assert kw["Key"] not in objects and kw["IfNoneMatch"] == "*"
            objects[kw["Key"]] = kw["Body"].read()

        client.list_objects_v2.side_effect = lambda **kw: {"Contents": [{"Key": k} for k in objects]}
        client.put_object.side_effect = upload
        client.download_file.side_effect = lambda b, k, p: Path(p).write_bytes(objects[k])
        assert load_day(spark, client, "bucket", DAY, df, 1) == "CREATED AND VERIFIED"
        assert load_day(spark, client, "bucket", DAY, df, 1) == "VERIFIED EXISTING"
        from pyspark.sql.functions import lit
        with pytest.raises(ValueError, match="content"):
            load_day(spark, client, "bucket", DAY, df.withColumn("name", lit("Bob")), 1)
        client.put_object.assert_called_once()
    finally:
        spark.stop()
