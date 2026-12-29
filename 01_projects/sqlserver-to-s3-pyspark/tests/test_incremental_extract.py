from datetime import date
import pytest
from sqlserver_to_s3.incremental_extract import daily_config, validate_snapshot

DAY = date(2024, 2, 29)
CONFIG = {"sqlserver": {"table": "dbo.Athletes_Big", "num_partitions": 8}}
GOOD = dict(rows=145054, athletes=145054, first_day=DAY, last_day=DAY,
            batch=60, last_batch=60)


def test_leap_day_and_original_config():
    sql = daily_config(CONFIG, DAY)["sqlserver"]
    assert "load_year = 2024 AND load_month = 2 AND load_day = 29" in sql["table"]
    assert "load_date = CONVERT(date, '20240229', 112)" in sql["table"]
    assert sql["num_partitions"] == 1
    assert CONFIG["sqlserver"] == {"table": "dbo.Athletes_Big", "num_partitions": 8}


def test_reject_text():
    with pytest.raises(ValueError):
        daily_config(CONFIG, "20240229")


def test_complete():
    validate_snapshot(DAY, GOOD)


@pytest.mark.parametrize("change", [
    dict(rows=0), dict(rows=145053), dict(athletes=145053),
    dict(first_day=date(2024, 2, 28)), dict(last_day=date(2024, 3, 1)),
    dict(last_batch=61), dict(batch=None, last_batch=None)])
def test_reject_bad_day(change):
    with pytest.raises(ValueError):
        validate_snapshot(DAY, {**GOOD, **change})
