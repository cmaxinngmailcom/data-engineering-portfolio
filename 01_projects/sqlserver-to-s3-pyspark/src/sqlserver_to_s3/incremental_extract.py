"""Read one Athletes_Big snapshot. No data writes or checkpoint updates."""
import argparse
from datetime import date


def daily_config(config, day):
    """Reuse the Phase 2 JDBC reader with a filtered dbtable and one connection."""
    sql = config["sqlserver"]
    if type(day) is not date or sql["table"] != "dbo.Athletes_Big":
        raise ValueError("Expected a calendar date and dbo.Athletes_Big")
    query = (
        "(SELECT * FROM dbo.Athletes_Big "
        f"WHERE load_year = {day.year} AND load_month = {day.month} "
        f"AND load_day = {day.day} AND load_date = CONVERT(date, '{day:%Y%m%d}', 112)"
        ") AS daily_snapshot"
    )
    return {**config, "sqlserver": {**sql, "table": query, "num_partitions": 1}}


def extract_day(spark, config, day):
    from sqlserver_to_s3.sqlserver_reader import read_sqlserver_table
    return read_sqlserver_table(spark, daily_config(config, day))


def validate_snapshot(day, stats, expected=145054):
    """The fixed count is specific to the verified 70-day demo dataset."""
    if (stats["rows"] != expected or stats["athletes"] != expected
            or stats["first_day"] != day or stats["last_day"] != day
            or stats["batch"] is None or stats["batch"] != stats["last_batch"]):
        raise ValueError(f"Incomplete or unexpected snapshot for {day}: {stats}")


def main():
    from sqlserver_to_s3.config import load_config
    from sqlserver_to_s3.spark_session import create_spark_session
    from pyspark.sql import functions as F

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--next", action="store_true", help="Read the S3 checkpoint")
    args = parser.parse_args()
    config = load_config("configs/dev.yaml")
    settings = load_config("configs/phase3.yaml")["watermark"]
    aws, sp = config["aws"], config["spark"]
    if settings["source_table"] != config["sqlserver"]["table"]:
        raise ValueError("Watermark and JDBC tables differ")
    if args.next:
        import boto3
        from sqlserver_to_s3.watermark import WatermarkStore
        session = boto3.Session(profile_name=aws["profile"], region_name=aws["region"])
        store = WatermarkStore(session.client("s3"), aws["bucket_name"], settings)
        pending = store.next_day()
        if pending is None:
            print("No pending days in the configured range.")
            return
        day = pending.day
    else:
        day = date.fromisoformat(settings["start_date"])
    print(f"Read-only snapshot: {day}")
    spark = create_spark_session(
        app_name="AthletesDailyRead", master=sp["master"],
        jdbc_driver=sp["jdbc_driver"], hadoop_aws_package=sp["hadoop_aws_package"],
        aws_profile=aws["profile"], aws_region=aws["region"])
    try:
        df = extract_day(spark, config, day)
        stats = df.agg(
            F.count("*").alias("rows"), F.countDistinct("athlete_id").alias("athletes"),
            F.min("load_date").alias("first_day"), F.max("load_date").alias("last_day"),
            F.min("batch_id").alias("batch"), F.max("batch_id").alias("last_batch"),
        ).first().asDict()
        validate_snapshot(day, stats)
        print(f"PASS {day} | rows={stats['rows']} | athletes={stats['athletes']} "
              f"| batch={stats['batch']} | watermark unchanged")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
