"""NYC Sarı Taksi Canlı Akış Üreticisi (Kafka Producer).

Aşama 1'de temizlenen 25-31 Ocak 2024 (test haftası) yolculuklarını gerçek zamanlı
JSON olayları olarak Apache Kafka'ya (varsayılan topic: 'nyc-taxi-trips') gönderir.

Örnek kullanım (Docker içi):
    docker compose exec jupyter python streaming/producer.py --rate 40 --max-events 2000
Host makineden:
    python streaming/producer.py --bootstrap localhost:9094 --rate 40 --max-events 2000
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

PROJECT_ROOT = Path(__file__).resolve().parent.parent
PROCESSED_TRIPS_DIR = PROJECT_ROOT / "data" / "processed" / "trips_clean.parquet"


def load_test_trips(max_events: int) -> pd.DataFrame:
    if not PROCESSED_TRIPS_DIR.exists():
        raise FileNotFoundError(
            f"Temizlenmiş veri bulunamadı: {PROCESSED_TRIPS_DIR}. Önce 01_preprocessing_mapreduce.ipynb çalıştırın."
        )

    cols = [
        "tpep_pickup_datetime",
        "pickup_day",
        "PULocationID",
        "DOLocationID",
        "passenger_count",
        "trip_distance",
        "pickup_hour",
        "pickup_dayofweek",
        "is_weekend",
        "RatecodeID",
        "payment_label",
        "time_of_day",
        "fare_amount",
        "tip_amount",
        "total_amount",
        "trip_duration_min",
    ]
    df = pd.read_parquet(PROCESSED_TRIPS_DIR, columns=cols)
    # Test haftasından (25-31 Ocak) kronolojik sıralı akış
    test_df = df[df["pickup_day"] >= 25].sort_values("tpep_pickup_datetime")
    if max_events > 0 and len(test_df) > max_events:
        # Gün içi çeşitlilik için düzenli aralıkla örnekle
        step = max(1, len(test_df) // max_events)
        test_df = test_df.iloc[::step].head(max_events)
    return test_df.reset_index(drop=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="NYC Yellow Taxi Kafka Producer")
    parser.add_argument(
        "--bootstrap",
        default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        help="Kafka bootstrap adresi (varsayılan: kafka:9092)",
    )
    parser.add_argument(
        "--topic",
        default=os.environ.get("KAFKA_TOPIC", "nyc-taxi-trips"),
        help="Kafka topic adı (varsayılan: nyc-taxi-trips)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=40.0,
        help="Saniyede gönderilecek olay sayısı (varsayılan: 40)",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=2000,
        help="Toplam gönderilecek maksimum olay sayısı (0 = sınırsız, varsayılan: 2000)",
    )
    args = parser.parse_args()

    print(f"[Producer] Veri yükleniyor: {PROCESSED_TRIPS_DIR}")
    trips_pdf = load_test_trips(args.max_events)
    print(
        f"[Producer] {len(trips_pdf):,} test yolculuğu hazır | "
        f"Broker={args.bootstrap} | Topic={args.topic} | Hız={args.rate} msg/sn"
    )

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
        acks=1,
        linger_ms=20,
    )

    interval = 1.0 / max(args.rate, 1.0)
    sent = 0
    t0 = time.time()

    try:
        for idx, row in trips_pdf.iterrows():
            event = {
                "event_id": int(idx) + 1,
                "event_ts": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "pickup_datetime": str(row["tpep_pickup_datetime"]),
                "PULocationID": int(row["PULocationID"]),
                "DOLocationID": int(row["DOLocationID"]),
                "passenger_count": int(row["passenger_count"]),
                "trip_distance": float(row["trip_distance"]),
                "pickup_hour": int(row["pickup_hour"]),
                "pickup_dayofweek": int(row["pickup_dayofweek"]),
                "is_weekend": int(row["is_weekend"]),
                "RatecodeID": int(row["RatecodeID"]),
                "payment_label": str(row["payment_label"]),
                "time_of_day": str(row["time_of_day"]),
                "fare_amount": float(row["fare_amount"]),
                "tip_amount": float(row["tip_amount"]),
                "total_amount": float(row["total_amount"]),
                "actual_duration_min": float(row["trip_duration_min"]),
            }
            producer.send(args.topic, key=event["PULocationID"], value=event)
            sent += 1

            if sent % 200 == 0:
                producer.flush()
                elapsed = time.time() - t0
                print(
                    f"[Producer] Gönderilen: {sent:>5,} / {len(trips_pdf):,} "
                    f"({sent / max(elapsed, 0.1):.1f} msg/sn) | "
                    f"Son olay: PU={event['PULocationID']} -> DO={event['DOLocationID']} "
                    f"({event['trip_distance']:.1f} mil, ${event['total_amount']:.2f})"
                )

            target_t = t0 + sent * interval
            sleep_s = target_t - time.time()
            if sleep_s > 0:
                time.sleep(sleep_s)

        producer.flush()
        print(f"[Producer] Tamamlandı! Toplam {sent:,} olay {time.time() - t0:.1f} sn içinde gönderildi.")
    except KeyboardInterrupt:
        producer.flush()
        print(f"\n[Producer] Kullanıcı tarafından durduruldu. Toplam gönderilen: {sent:,}")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
