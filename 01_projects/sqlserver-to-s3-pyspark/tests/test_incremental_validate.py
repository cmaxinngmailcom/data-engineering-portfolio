from datetime import date
from unittest.mock import Mock
import pytest
from sqlserver_to_s3.incremental_validate import check, download, reconcile

DAY = date(2024, 1, 1)
GOOD = dict(rows=2, athlete_id=2, athlete_sk=2, athlete_hash_key=2,
            null_rows=0, wrong_date=0, batches=1, batch=1)


@pytest.mark.parametrize("field,value", [
    ("rows", 1), ("athlete_id", 1), ("athlete_sk", 1), ("athlete_hash_key", 1),
    ("null_rows", 1), ("wrong_date", 1), ("batches", 2), ("batch", 2)])
def test_bad_snapshot(field, value):
    with pytest.raises(ValueError, match="FAIL"):
        check({"SQL": GOOD, "S3": {**GOOD, field: value}}, 2)


def test_missing(tmp_path):
    client = Mock()
    client.list_objects_v2.return_value = {}
    with pytest.raises(FileNotFoundError):
        download(client, "bucket", DAY, tmp_path / "missing.parquet")
    client.download_file.assert_not_called()


def test_spark(tmp_path):
    from pyspark.sql import SparkSession, functions as F
    spark = (SparkSession.builder.master("local[2]").appName("LocalValidation")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        df = spark.sql("""SELECT id athlete_sk, CAST(id AS STRING) athlete_hash_key,
            id athlete_id, 1 batch_id, 'demo' source_system,
            TIMESTAMP '2024-01-01 00:00:01' load_timestamp, DATE '2024-01-01' load_date,
            2024 load_year, 1 load_month, 1 load_day, CAST(NULL AS STRING) name
            FROM range(2)""")
        uri = (tmp_path.resolve() / "data").as_uri()
        df.write.parquet(uri)
        target = spark.read.parquet(uri)
        assert reconcile(df, target, DAY, 2)["S3"] == GOOD
        with pytest.raises(ValueError, match="column"):
            reconcile(df, target.drop("name"), DAY, 2)
        with pytest.raises(ValueError, match="contents"):
            reconcile(df, target.withColumn("name", F.lit("changed")), DAY, 2)
        bad = (target.withColumn("athlete_id", F.lit(1).cast("long"))
               .withColumn("load_day", F.lit(2))
               .withColumn("source_system", F.lit(None).cast("string")))
        with pytest.raises(ValueError, match="duplicate.*null_rows=2.*wrong_date=2"):
            reconcile(df, bad, DAY, 2)
    finally:
        spark.stop()
