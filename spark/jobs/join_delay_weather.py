"""Spark Structured Streaming: IRIS delays ⋈ Open-Meteo weather → ClickHouse + MinIO.

Analytical question: how do precipitation, wind gusts, and visibility relate to
arrival/departure delays at Hamburg-area hubs and district stations (± lookback window).
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


def env(name: str, default: str) -> str:
    return os.environ.get(name, default).strip()


IRIS_SCHEMA = StructType(
    [
        StructField("source", StringType()),
        StructField("fetched_at", StringType()),
        StructField("station_eva", StringType()),
        StructField("station_name", StringType()),
        StructField("role", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("stop_id", StringType()),
        StructField("category", StringType()),
        StructField("number", StringType()),
        StructField("line", StringType()),
        StructField("event", StringType()),
        StructField("planned_time", StringType()),
        StructField("changed_time", StringType()),
        StructField("delay_min", IntegerType()),
        StructField("planned_platform", StringType()),
        StructField("changed_platform", StringType()),
        StructField("status", StringType()),
        StructField("cancelled", BooleanType()),
        StructField("hidden", BooleanType()),
        StructField("origin", StringType()),
        StructField("destination", StringType()),
    ]
)

WEATHER_SCHEMA = StructType(
    [
        StructField("source", StringType()),
        StructField("fetched_at", StringType()),
        StructField("station_eva", StringType()),
        StructField("station_name", StringType()),
        StructField("role", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("observation_time", StringType()),
        StructField("temperature_c", DoubleType()),
        StructField("relative_humidity_pct", DoubleType()),
        StructField("precipitation_mm", DoubleType()),
        StructField("rain_mm", DoubleType()),
        StructField("snowfall_cm", DoubleType()),
        StructField("weather_code", IntegerType()),
        StructField("cloud_cover_pct", DoubleType()),
        StructField("wind_speed_kmh", DoubleType()),
        StructField("wind_direction_deg", DoubleType()),
        StructField("wind_gusts_kmh", DoubleType()),
        StructField("visibility_m", DoubleType()),
    ]
)


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("gabi-join-delay-weather")
        .config("spark.sql.session.timeZone", "Europe/Berlin")
        .getOrCreate()
    )


def kafka_stream(spark: SparkSession, topic: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
        .option("subscribe", topic)
        .option("startingOffsets", env("STARTING_OFFSETS", "latest"))
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_iris(raw: DataFrame) -> DataFrame:
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), IRIS_SCHEMA).alias("j"),
        F.col("partition").cast(IntegerType()).alias("kafka_partition"),
        F.col("offset").cast(LongType()).alias("kafka_offset"),
    ).select("j.*", "kafka_partition", "kafka_offset")

    # Fetchers emit "2026-11-30T14:05+01:00"; Spark's default cast rejects an offset without seconds.
    planned = F.to_timestamp("planned_time", "yyyy-MM-dd'T'HH:mmXXX")
    changed = F.to_timestamp("changed_time", "yyyy-MM-dd'T'HH:mmXXX")
    return (
        parsed.withColumn("planned_time_ts", planned)
        .withColumn("changed_time_ts", changed)
        .withColumn("fetched_at_ts", F.to_timestamp("fetched_at"))
        .withColumn("event_time", F.coalesce(changed, planned, F.col("fetched_at_ts")))
        .withColumn("cancelled_u8", F.when(F.col("cancelled"), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("hidden_u8", F.when(F.col("hidden"), F.lit(1)).otherwise(F.lit(0)))
        .withWatermark("event_time", "45 minutes")
    )


def parse_weather(raw: DataFrame) -> DataFrame:
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), WEATHER_SCHEMA).alias("j"),
        F.col("partition").cast(IntegerType()).alias("kafka_partition"),
        F.col("offset").cast(LongType()).alias("kafka_offset"),
    ).select("j.*", "kafka_partition", "kafka_offset")
    return (
        parsed.withColumn("observation_time_ts", F.to_timestamp("observation_time"))
        .withColumn("fetched_at_ts", F.to_timestamp("fetched_at"))
        .withWatermark("observation_time_ts", "45 minutes")
    )


def clickhouse_opts() -> dict[str, str]:
    return {
        "url": env("CLICKHOUSE_URL", "jdbc:clickhouse://clickhouse:8123/gabi"),
        "user": env("CLICKHOUSE_USER", "gabi"),
        "password": env("CLICKHOUSE_PASSWORD", "change_me"),
        "driver": "com.clickhouse.jdbc.ClickHouseDriver",
    }


def write_jdbc(df: DataFrame, table: str) -> None:
    if df.rdd.isEmpty():
        return
    (
        df.write.format("jdbc")
        .options(**clickhouse_opts())
        .option("dbtable", table)
        .option("batchsize", "5000")
        .mode("append")
        .save()
    )


def lake_enabled() -> bool:
    return env("LAKE_ENABLED", "true").lower() in ("1", "true", "yes")


def write_lake(df: DataFrame, path: str) -> None:
    if not lake_enabled() or df.rdd.isEmpty():
        return
    # One file per batch instead of one per partition (3 Kafka / 6 shuffle partitions):
    # batches are a few hundred rows, so splitting them only multiplies tiny files.
    df.coalesce(1).write.mode("append").parquet(path)


def write_dq(spark: SparkSession, rows: list[dict]) -> None:
    write_jdbc(spark.createDataFrame(rows), "gabi.dq_metrics")


def join_facts(iris: DataFrame, weather: DataFrame, lookback: int) -> DataFrame:
    iris, weather = iris.alias("i"), weather.alias("w")
    return (
        iris.join(
            weather,
            on=(
                (F.col("i.station_eva") == F.col("w.station_eva"))
                & (
                    F.col("i.event_time")
                    >= F.col("w.observation_time_ts") - F.expr(f"INTERVAL {lookback} MINUTES")
                )
                & (F.col("i.event_time") <= F.col("w.observation_time_ts") + F.expr("INTERVAL 15 MINUTES"))
            ),
            how="inner",
        )
        .withColumn(
            "weather_offset_min",
            (
                (F.unix_timestamp("i.event_time") - F.unix_timestamp("w.observation_time_ts")) / 60.0
            ).cast(IntegerType()),
        )
        .select(
            F.col("i.station_eva").alias("station_eva"),
            F.col("i.station_name").alias("station_name"),
            F.col("i.role").alias("role"),
            F.col("i.stop_id").alias("stop_id"),
            F.col("i.event").alias("event"),
            F.col("i.line").alias("line"),
            F.col("i.planned_time_ts").alias("planned_time"),
            F.col("i.changed_time_ts").alias("changed_time"),
            F.col("i.event_time").alias("event_time"),
            F.col("i.delay_min").alias("delay_min"),
            F.col("i.cancelled_u8").alias("cancelled"),
            F.col("w.observation_time_ts").alias("observation_time"),
            F.col("w.temperature_c").alias("temperature_c"),
            F.col("w.precipitation_mm").alias("precipitation_mm"),
            F.col("w.rain_mm").alias("rain_mm"),
            F.col("w.snowfall_cm").alias("snowfall_cm"),
            F.col("w.weather_code").alias("weather_code"),
            F.col("w.wind_speed_kmh").alias("wind_speed_kmh"),
            F.col("w.wind_gusts_kmh").alias("wind_gusts_kmh"),
            F.col("w.visibility_m").alias("visibility_m"),
            F.col("weather_offset_min"),
        )
    )


def iris_rows(iris: DataFrame) -> DataFrame:
    return iris.select(
        F.col("source"),
        F.col("fetched_at_ts").alias("fetched_at"),
        F.col("station_eva"),
        F.col("station_name"),
        F.col("role"),
        F.col("latitude"),
        F.col("longitude"),
        F.col("stop_id"),
        F.col("category"),
        F.col("number"),
        F.col("line"),
        F.col("event"),
        F.col("planned_time_ts").alias("planned_time"),
        F.col("changed_time_ts").alias("changed_time"),
        F.col("delay_min"),
        F.col("planned_platform"),
        F.col("changed_platform"),
        F.col("status"),
        F.col("cancelled_u8").alias("cancelled"),
        F.col("hidden_u8").alias("hidden"),
        F.col("origin"),
        F.col("destination"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
    )


def weather_rows(weather: DataFrame) -> DataFrame:
    return weather.select(
        F.col("source"),
        F.col("fetched_at_ts").alias("fetched_at"),
        F.col("station_eva"),
        F.col("station_name"),
        F.col("role"),
        F.col("latitude"),
        F.col("longitude"),
        F.col("observation_time_ts").alias("observation_time"),
        F.col("temperature_c"),
        F.col("relative_humidity_pct"),
        F.col("precipitation_mm"),
        F.col("rain_mm"),
        F.col("snowfall_cm"),
        F.col("weather_code"),
        F.col("cloud_cover_pct"),
        F.col("wind_speed_kmh"),
        F.col("wind_direction_deg"),
        F.col("wind_gusts_kmh"),
        F.col("visibility_m"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
    )


def main() -> None:
    lookback = int(env("JOIN_LOOKBACK_MINUTES", "30"))
    lake = env("LAKE_BASE", "s3a://gabi/lake").rstrip("/")
    # Local checkpoints are more reliable on first boot than S3A.
    checkpoint = env("CHECKPOINT_BASE", "/checkpoints").rstrip("/")
    # Without a trigger Spark starts the next micro-batch as soon as the last one ends;
    # every batch writes offset/commit/state files and new ClickHouse parts.
    trigger = env("TRIGGER_INTERVAL", "1 minute")

    spark = build_spark()
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))

    iris = parse_iris(kafka_stream(spark, env("KAFKA_TOPIC_IRIS", "iris.stops")))
    weather = parse_weather(kafka_stream(spark, env("KAFKA_TOPIC_WEATHER", "weather.observations")))
    joined = join_facts(iris, weather, lookback)
    iris_out = iris_rows(iris)
    weather_out = weather_rows(weather)

    def iris_batch(df: DataFrame, batch_id: int) -> None:
        df.persist()
        n = df.count()
        write_jdbc(df, "gabi.iris_stops")
        write_lake(df, f"{lake}/iris_stops")
        if n:
            null_delay = df.filter(F.col("delay_min").isNull()).count() / float(n)
            outliers = df.filter(F.col("delay_min").isNotNull() & (F.abs(F.col("delay_min")) > 180)).count() / float(n)
            write_dq(
                spark,
                [
                    {"batch_id": batch_id, "metric": "iris_rows", "value": float(n), "details": ""},
                    {
                        "batch_id": batch_id,
                        "metric": "iris_delay_null_rate",
                        "value": float(null_delay),
                        "details": "cancelled / missing ct-pt inflate this",
                    },
                    {
                        "batch_id": batch_id,
                        "metric": "delay_outlier_rate_gt_180",
                        "value": float(outliers),
                        "details": "share of iris rows with |delay_min| > 180",
                    },
                ],
            )
        df.unpersist()

    def weather_batch(df: DataFrame, batch_id: int) -> None:
        df.persist()
        n = df.count()
        write_jdbc(df, "gabi.weather_observations")
        write_lake(df, f"{lake}/weather_observations")
        if n:
            null_precip = df.filter(F.col("precipitation_mm").isNull()).count() / float(n)
            write_dq(
                spark,
                [
                    {"batch_id": batch_id, "metric": "weather_rows", "value": float(n), "details": ""},
                    {
                        "batch_id": batch_id,
                        "metric": "weather_precip_null_rate",
                        "value": float(null_precip),
                        "details": "",
                    },
                ],
            )
        df.unpersist()

    def fact_batch(df: DataFrame, batch_id: int) -> None:
        df.persist()
        n = df.count()
        with_batch = df.withColumn("batch_id", F.lit(batch_id).cast(LongType()))
        write_jdbc(with_batch, "gabi.delay_weather_fact")
        write_lake(with_batch, f"{lake}/delay_weather_fact")
        if n:
            avg_delay = df.filter(F.col("delay_min").isNotNull()).agg(F.avg("delay_min")).collect()
            avg_val = float(avg_delay[0][0]) if avg_delay and avg_delay[0][0] is not None else 0.0
            write_dq(
                spark,
                [
                    {"batch_id": batch_id, "metric": "fact_rows", "value": float(n), "details": ""},
                    {
                        "batch_id": batch_id,
                        "metric": "fact_avg_delay_min",
                        "value": avg_val,
                        "details": "mean delay_min over joined rows with non-null delay",
                    },
                ],
            )
        df.unpersist()

    (
        iris_out.writeStream.outputMode("append")
        .option("checkpointLocation", f"{checkpoint}/iris_stops")
        .trigger(processingTime=trigger)
        .foreachBatch(iris_batch)
        .start()
    )
    (
        weather_out.writeStream.outputMode("append")
        .option("checkpointLocation", f"{checkpoint}/weather_observations")
        .trigger(processingTime=trigger)
        .foreachBatch(weather_batch)
        .start()
    )
    (
        joined.writeStream.outputMode("append")
        .option("checkpointLocation", f"{checkpoint}/delay_weather_fact")
        .trigger(processingTime=trigger)
        .foreachBatch(fact_batch)
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
