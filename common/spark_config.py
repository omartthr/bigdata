"""Ortak SparkSession kurulumu, dosya yolları ve sürüm sabitleri (8 GB RAM uyumlu)."""

from __future__ import annotations

import os
from pathlib import Path
from pyspark.sql import SparkSession

# Proje dizinleri
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
MODELS_DIR = PROJECT_ROOT / "models"
CHECKPOINTS_DIR = PROJECT_ROOT / "checkpoints"
FIGURES_DIR = PROJECT_ROOT / "rapor" / "figures"

# Ham ve işlenmiş veri yolları
RAW_TRIPS_FILE = RAW_DATA_DIR / "yellow_tripdata_2024-01.parquet"
RAW_ZONES_FILE = RAW_DATA_DIR / "taxi_zone_lookup.csv"
PROCESSED_TRIPS_DIR = PROCESSED_DATA_DIR / "trips_clean.parquet"
PROCESSED_ZONES_DIR = PROCESSED_DATA_DIR / "zones_clean.parquet"
MODEL_BEST_DIR = MODELS_DIR / "eta_best_model"

# Kafka varsayılan ayarları
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "nyc-taxi-trips")

# Spark & JVM Paket sürümleri (PySpark 3.5.8 / Scala 2.12 uyumlu)
SPARK_VERSION = "3.5.8"
GRAPHFRAMES_VERSION = "0.12.3"
SPARK_PACKAGES = [
    f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}",
    f"io.graphframes:graphframes-spark3_2.12:{GRAPHFRAMES_VERSION}",
]


def create_spark_session(
    app_name: str = "YMH421-NYC-Taxi",
    memory: str | None = None,
    shuffle_partitions: int | None = None,
    enable_checkpoint: bool = False,
) -> SparkSession:
    """8 GB RAM ortamı için optimize edilmiş SparkSession oluşturur."""
    driver_memory = memory or os.environ.get("SPARK_DRIVER_MEMORY", "2g")
    partitions = str(
        shuffle_partitions or os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8")
    )

    cached_jars = sorted(str(p) for p in Path("/root/.ivy2/jars").glob("*.jar"))

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", partitions)
        .config("spark.default.parallelism", partitions)
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if cached_jars:
        builder = builder.config("spark.jars", ",".join(cached_jars))
    else:
        builder = builder.config("spark.jars.packages", ",".join(SPARK_PACKAGES))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    if enable_checkpoint:
        CHECKPOINTS_DIR.mkdir(parents=True, exist_ok=True)
        spark.sparkContext.setCheckpointDir(str(CHECKPOINTS_DIR / "graphframes"))

    return spark
