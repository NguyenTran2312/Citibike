"""Trạng thái DST của thời gian địa phương New York (contracts.md mục 1.2)."""
from pyspark.sql import Column
from pyspark.sql import functions as F

NY = "America/New_York"
OK = "OK"
AMBIGUOUS = "AMBIGUOUS"
NONEXISTENT = "NONEXISTENT"


def _fits(local_ts: Column, offset_hours: int) -> Column:
    """True nếu local_ts là giờ New York của thời điểm UTC = local_ts + offset."""
    utc = local_ts + F.expr(f"INTERVAL {offset_hours} HOURS")
    return F.from_utc_timestamp(utc, NY) == local_ts


def dst_status(local_ts: Column) -> Column:
    """local_ts là giờ địa phương kiểu timestamp. Phiên Spark phải có timezone UTC."""
    return (F.when(local_ts.isNull(), F.lit(None))
             .when(_fits(local_ts, 4) & _fits(local_ts, 5), F.lit(AMBIGUOUS))
             .when(~_fits(local_ts, 4) & ~_fits(local_ts, 5), F.lit(NONEXISTENT))
             .otherwise(F.lit(OK)))
