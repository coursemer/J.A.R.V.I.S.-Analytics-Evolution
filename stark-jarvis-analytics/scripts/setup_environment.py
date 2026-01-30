#!/usr/bin/env python3
"""
setup_environment.py
Installe / vérifie les dépendances et initialise une SparkSession minimale pour Delta Lake.
"""
from __future__ import annotations
import subprocess
import sys
from pyspark.sql import SparkSession

REQUIRED_PACKAGES = ["pyspark==3.3.2", "delta-spark==2.4.0"]


def ensure_installed(packages: list[str]) -> None:
    for pkg in packages:
        try:
            __import__(pkg.split("==")[0])
        except Exception:
            print(f"Installation de {pkg} via pip...")
            subprocess.check_call([sys.executable, "-m", "pip", "install", pkg])


def get_spark_session(app_name: str = "stark_setup") -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    return spark


def main() -> None:
    ensure_installed(REQUIRED_PACKAGES)
    spark = get_spark_session()
    print("Spark & Delta config OK")
    print(spark.sparkContext.getConf().getAll())
    # Création d'un catalog ou DB de fallback
    try:
        spark.sql("CREATE CATALOG IF NOT EXISTS stark_industries_catalog")
        print("Catalog stark_industries_catalog OK")
    except Exception:
        spark.sql("CREATE DATABASE IF NOT EXISTS stark_industries_catalog_raw")
        print("Fallback DB created: stark_industries_catalog_raw")
    spark.stop()


if __name__ == "__main__":
    main()
