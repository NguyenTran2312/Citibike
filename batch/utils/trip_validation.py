"""Silver trips: validity flag for time ordering (BAT-11).

Proposal, pending confirmation by Khang (contracts 1.2): rows are never dropped
here. Each row gets one trip_validity value:
  UNPARSABLE            start or end time could not be parsed
  UNCERTAIN             start or end falls in a DST gap or overlap, so the order cannot be decided
  ENDED_BEFORE_STARTED  both times are certain and ended_at_local < started_at_local
  OK                    otherwise

Input must come from batch.utils.trip_times.with_local_times.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from batch.utils.timezone import OK as TZ_OK

UNPARSABLE = "UNPARSABLE"
UNCERTAIN = "UNCERTAIN"
ENDED_BEFORE_STARTED = "ENDED_BEFORE_STARTED"
VALID = "OK"


def trip_validity(df: DataFrame) -> DataFrame:
    started_certain = F.col("started_tz_status") == TZ_OK
    ended_certain = F.col("ended_tz_status") == TZ_OK
    return df.withColumn(
        "trip_validity",
        F.when(F.col("started_at_local").isNull() | F.col("ended_at_local").isNull(),
               F.lit(UNPARSABLE))
         .when(~(started_certain & ended_certain), F.lit(UNCERTAIN))
         .when(F.col("ended_at_local") < F.col("started_at_local"), F.lit(ENDED_BEFORE_STARTED))
         .otherwise(F.lit(VALID)),
    )
