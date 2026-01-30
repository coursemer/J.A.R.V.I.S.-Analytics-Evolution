#!/usr/bin/env python3
"""
ingest_arc_reactor_data.py
Simule la lecture de données de télémétrie Arc Reactor et écrit en Delta.
Écrit par défaut dans `data/delta_tables/raw/arc_reactor_telemetry` si S3A non configuré.
"""
from __future__ import annotations
import os
import random
from datetime import datetime, timedelta
from typing import List
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType


def get_spark_session(app_name: str = "arc_reactor_ingest") -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    builder = builder.config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0")
    builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    builder = builder.config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

    # Si des configs S3A sont passées via env, on les applique
    s3a_endpoint = os.environ.get("S3A_ENDPOINT")
    if s3a_endpoint:
        builder = builder.config("spark.hadoop.fs.s3a.endpoint", s3a_endpoint)
        builder = builder.config("spark.hadoop.fs.s3a.access.key", os.environ.get("S3A_ACCESS_KEY", ""))
        builder = builder.config("spark.hadoop.fs.s3a.secret.key", os.environ.get("S3A_SECRET_KEY", ""))
        builder = builder.config("spark.hadoop.fs.s3a.path.style.access", os.environ.get("S3A_PATH_STYLE", "true"))

    return builder.getOrCreate()


def simulate_telemetry(n_rows: int = 100) -> List[dict]:
    reactors = ["AR-01", "AR-02", "AR-03"]
    now = datetime.utcnow()
    rows: List[dict] = []
    for _ in range(n_rows):
        reactor = random.choice(reactors)
        ts = now - timedelta(minutes=random.randint(0, 60))
        rows.append({
            "reactor_id": reactor,
            "timestamp": ts,
            "power_output": round(random.uniform(50.0, 1000.0), 2),
            "core_temperature": round(random.uniform(300.0, 1200.0), 2),
            "efficiency": round(random.uniform(0.6, 0.99), 4),
        })
    return rows


def write_delta(df_writer, path: str):
    df_writer.format("delta").mode("append").partitionBy("reactor_id").save(path)


def main() -> None:
    spark = get_spark_session()
    try:
        rows = simulate_telemetry(200)
        schema = StructType([
            StructField("reactor_id", StringType(), False),
            StructField("timestamp", TimestampType(), False),
            StructField("power_output", DoubleType(), False),
            StructField("core_temperature", DoubleType(), False),
            StructField("efficiency", DoubleType(), False),
        ])
        df = spark.createDataFrame(rows, schema=schema)

        # Destination : S3A si configuré, sinon dossier local data/delta_tables
        if os.environ.get("S3A_ENDPOINT"):
            dest = os.environ.get("DELTA_PATH", "s3a://jarvis-delta/warehouse/raw/arc_reactor_telemetry")
        else:
            dest_root = os.path.join(os.path.dirname(__file__), "..", "data", "delta_tables")
            os.makedirs(dest_root, exist_ok=True)
            dest = os.path.join(dest_root, "raw_arc_reactor_telemetry")

        print(f"Écriture Delta vers: {dest}")
        write_delta(df.write, dest)
        print("Écriture terminée.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
