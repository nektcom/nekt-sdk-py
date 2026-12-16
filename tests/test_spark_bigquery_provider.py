"""The Spark BigQuery read must always see the table as it is now (NEKT-7555).

The spark-bigquery connector caches read sessions per table by default (``enableReadSessionCaching``),
separately from its table-metadata cache (``cacheExpirationTimeInMinutes``). With the session cached, a
notebook that saves a table and reads it back in the same run gets the rows of an earlier read: measured on
Dataproc and against real BigQuery, where a later overwrite built from that read dropped rows.
"""

from unittest.mock import MagicMock

from nekt.provider.spark_bigquery import SparkBigQueryProvider


def _spark() -> MagicMock:
    spark = MagicMock()
    reader = spark.read.format.return_value
    # Every `.option(...)` returns the same reader, so all calls land on one mock.
    reader.option.return_value = reader
    return spark


def test_a_load_never_reuses_a_cached_read_session() -> None:
    spark = _spark()

    SparkBigQueryProvider(spark).load("project.dataset.table")

    reader = spark.read.format.return_value
    options = {call.args[0]: call.args[1] for call in reader.option.call_args_list}
    assert options.get("enableReadSessionCaching") == "false"
    assert options.get("cacheExpirationTimeInMinutes") == "0"
    assert options.get("table") == "project.dataset.table"
