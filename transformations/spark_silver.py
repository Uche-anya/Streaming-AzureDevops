"""OPTIONAL — PySpark version of the bronze -> silver transformation.

This module exists to demonstrate the *scale-out* path. It is intentionally NOT
wired into the Airflow DAG or the test suite, and PySpark is left commented in
``requirements.txt`` so the core demo stays lightweight. The pandas
implementation in ``transformations/silver.py`` is the one that actually runs.

To execute this you would:
    pip install pyspark==3.5.1
    spark-submit transformations/spark_silver.py

The structure mirrors a real Spark batch/streaming job: read JSON, select &
flatten nested struct columns, cast types, filter nulls, deduplicate, write
parquet partitioned for efficient downstream reads.
"""

from __future__ import annotations

from utils.config import settings


def build_silver_spark() -> None:  # pragma: no cover - illustrative only
    # Imported lazily so the rest of the project never requires PySpark.
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.appName("user-streaming-silver")
        .getOrCreate()
    )

    bronze_glob = str(settings.bronze_dir / "users_*.json")
    raw = spark.read.json(bronze_glob)

    silver = (
        raw.select(
            F.col("record.login.uuid").alias("user_id"),
            F.col("record.name.first").alias("first_name"),
            F.col("record.name.last").alias("last_name"),
            F.col("record.gender").alias("gender"),
            F.lower(F.col("record.email")).alias("email"),
            F.col("record.location.country").alias("country"),
            F.col("record.location.city").alias("city"),
            F.to_date(F.col("record.registered.date")).alias("registered_date"),
            F.col("record.dob.age").cast("int").alias("age"),
            F.to_timestamp(F.col("_ingest_ts")).alias("ingest_ts"),
        )
        .where(
            F.col("user_id").isNotNull()
            & F.col("email").isNotNull()
            & F.col("country").isNotNull()
        )
        .dropDuplicates(["user_id"])
    )

    out_path = str(settings.silver_dir / "users_silver_spark.parquet")
    silver.write.mode("overwrite").parquet(out_path)
    spark.stop()


if __name__ == "__main__":  # pragma: no cover
    build_silver_spark()
