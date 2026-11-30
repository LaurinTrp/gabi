"""Batch backfill: fetcher JSONL archive → ClickHouse (iris_stops, weather_observations, delay_weather_fact)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from join_delay_weather import (
    build_spark,
    env,
    iris_rows,
    join_facts,
    parse_iris,
    parse_weather,
    weather_rows,
    write_jdbc,
)


def read_archive(spark: SparkSession, path: str) -> DataFrame:
    # parse_* expect the Kafka source columns; archive lines carry the same JSON record.
    return (
        spark.read.text(path)
        .withColumn("partition", F.lit(-1))
        .withColumn("offset", F.lit(-1))
    )


def latest(df: DataFrame, *keys: str) -> DataFrame:
    # Every poll re-publishes the same stop or observation; keep the newest snapshot.
    w = Window.partitionBy(*keys).orderBy(F.col("fetched_at_ts").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def main() -> None:
    raw = env("RAW_BASE", "/raw").rstrip("/")
    lookback = int(env("JOIN_LOOKBACK_MINUTES", "30"))

    spark = build_spark()
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))

    iris = parse_iris(read_archive(spark, f"{raw}/{env('KAFKA_TOPIC_IRIS', 'iris.stops')}/*.jsonl"))
    iris = latest(iris.filter(F.col("station_eva").isNotNull()), "station_eva", "stop_id", "event").cache()

    weather = parse_weather(read_archive(spark, f"{raw}/{env('KAFKA_TOPIC_WEATHER', 'weather.observations')}/*.jsonl"))
    weather = latest(
        weather.filter(F.col("station_eva").isNotNull() & F.col("observation_time_ts").isNotNull()),
        "station_eva",
        "observation_time_ts",
    ).cache()

    print(f"backfill: {iris.count()} train events, {weather.count()} weather observations", flush=True)

    write_jdbc(iris_rows(iris), "gabi.iris_stops")
    write_jdbc(weather_rows(weather), "gabi.weather_observations")

    facts = join_facts(iris, weather, lookback).withColumn("batch_id", F.lit(-1).cast("long")).cache()
    print(f"backfill: {facts.count()} joined facts", flush=True)
    write_jdbc(facts, "gabi.delay_weather_fact")

    print("backfill: done", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
