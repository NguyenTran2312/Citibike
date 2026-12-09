"""DST status of New York local wall-clock times (contracts.md 1.2).

Works on TIMESTAMP_NTZ values (a wall-clock reading with no time zone). Every
conversion names its zones explicitly, so results never depend on the Spark
session time zone (tests/batch/test_timezone.py runs them under two zones).
"""
from pyspark.sql import Column
from pyspark.sql import functions as F

NY = "America/New_York"
OK = "OK"
AMBIGUOUS = "AMBIGUOUS"
NONEXISTENT = "NONEXISTENT"


def _fits(local_ntz: Column, offset_hours: int) -> Column:
    """True if local_ntz is the New York wall clock of the UTC instant local_ntz + offset."""
    utc_wall = local_ntz + F.expr(f"INTERVAL {offset_hours} HOURS")
    return F.convert_timezone(F.lit("UTC"), F.lit(NY), utc_wall) == local_ntz


def dst_status(local_ntz: Column) -> Column:
    """OK, AMBIGUOUS (overlap: fits UTC-4 and UTC-5), NONEXISTENT (gap: fits neither); NULL for NULL."""
    return (F.when(local_ntz.isNull(), F.lit(None).cast("string"))
             .when(_fits(local_ntz, 4) & _fits(local_ntz, 5), F.lit(AMBIGUOUS))
             .when(~_fits(local_ntz, 4) & ~_fits(local_ntz, 5), F.lit(NONEXISTENT))
             .otherwise(F.lit(OK)))


def ny_instant(local_ntz: Column) -> Column:
    """The instant (Spark TIMESTAMP = Iceberg timestamptz) of a New York wall-clock time.

    Only meaningful when dst_status is OK: in a gap or overlap Java picks an offset,
    so callers must not use it there (contracts 1.2: no guessed offsets).
    """
    return F.make_timestamp_ltz(
        F.year(local_ntz), F.month(local_ntz), F.dayofmonth(local_ntz),
        F.hour(local_ntz), F.minute(local_ntz), F.extract(F.lit("SECOND"), local_ntz),
        F.lit(NY),
    )
