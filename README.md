# YMH421 Büyük Veri Analitiği: Apache Spark ile NYC Sarı Taksi Mobilite ve Yolculuk Süresi Analitiği

Bu proje, Ankara Üniversitesi Yazılım Mühendisliği **YMH421 – Büyük Veri Analitiği** dersi dönem projesi kapsamında geliştirilmiştir. Beş zorunlu aşamanın tamamı resmi **NYC TLC Yellow Taxi Trip Records (Ocak 2024, ~2.96 milyon yolculuk)** ve **Taxi Zone Lookup (265 taksi bölgesi)** veri setleri üzerinde bütünleşik bir veri boru hattı (end-to-end pipeline) olarak yürütülmektedir.

## Proje Mimarisi

```text
           +---------------- data/raw (Parquet + CSV) ----------------+
           v                                                          |
  [01] Ön İşleme + RDD MapReduce ──► data/processed/ (Temiz Parquet)  |
                                       ├──► [02] Spark MLlib Regresyon ──► models/eta_best_model
                                       ├──► [04] Spark SQL (Temp Views + 6 Analitik Sorgu)
                                       ├──► [05] GraphFrames (265 Bölge Mobilite Grafı)
                                       │                                        │
  streaming/producer.py ──JSON──► Kafka ("nyc-taxi-trips") ──► [03] Structured Streaming
                                                               (Zone JOIN + Canlı ETA Tahmini + 30 sn Pencere)
```

## Aşamalar ve Elde Edilen Bulgular

| # | Aşama | Dosya | Spark Bileşeni | Özet Bulgu |
|---|---|---|---|---|
| 1 | Veri Ön İşleme + MapReduce | `notebooks/01_preprocessing_mapreduce.ipynb` | DataFrame, **RDD** (`map`, `flatMap`, `reduceByKey`, `reduce`) | `2.96M` → `2.66M` (%89.67) temiz kayıt; `312,722` mil GPS hatası & `140,162` ortak NULL temizlendi; **\$71.53M** gelir ve `5.32M` bölge hareketi %100 doğrulandı |
| 2 | Makine Öğrenmesi (Regresyon) | `notebooks/02_mllib_regression.ipynb` | **MLlib** (`Pipeline`, `LR`, `RF`, `GBT`) | `637,501` test yolculuğunda **`GBTRegressor` RMSE = 4.789 dk, MAE = 3.162 dk, $R^2 = 0.8053$** (`LR`: 6.000 dk, `RF`: 5.087 dk) |
| 3 | Gerçek Zamanlı Veri İşleme | `notebooks/03_structured_streaming.ipynb` + `streaming/producer.py` | **Structured Streaming** + **Kafka 4.3.2 (KRaft)** | `1,200` canlı olay %100 kayıpsız işlendi; Aşama 2 modeliyle canlı ETA tahmini, 30 sn pencereler ve **98 alarm (%8.17)** |
| 4 | SQL Sorgulama ve Analiz | `notebooks/04_spark_sql.ipynb` | **Spark SQL** (Temp Views, 6 sorgu, çift JOIN, CTE, Window) | Havalimanları **%9.94** hacimle cironun **%28.07'sini (\$20.08M)** üretiyor; trafik hızı `05:00`'te `19.92 mph` → `17:00`'de `9.83 mph` |
| 5 | Graf Tabanlı Veri İşleme | `notebooks/05_graphframes.ipynb` | **GraphFrames `0.12.3`** (Degree, PageRank, CC/SCC, Motif) | `263` düğüm / `14,951` kenar; JFK (`outDegree=255/262`) süper-hub; `64` bölgelik güçlü çekirdek (SCC); `1,015` karşılıklı çift |

---

## 1. Kurulum (Docker — Önerilen)

Gereksinimler: **Docker Desktop (Compose v2)** ve en az **8 GB RAM**.

```bash
# 1) Resmi NYC TLC verilerini indir ve SHA-256 ile doğrula
python scripts/download_data.py

# 2) Apache Kafka (KRaft) ve Spark/JupyterLab konteynerlerini başlat
docker compose up -d --build

# 3) Tarayıcıdan aç:
#    JupyterLab : http://localhost:8888
#    Spark UI   : http://localhost:4040
```

> **8 GB RAM Notu:** Konteyner bellek limitleri (`kafka: 1g`, `jupyter: 3.5g`, `SPARK_DRIVER_MEMORY=2g`, `SPARK_SHUFFLE_PARTITIONS=8`) 8 GB RAM'li bilgisayarlarda sorunsuz çalışacak şekilde ayarlanmıştır. Bellek sıkışmaması için aynı anda tek notebook çalıştırın ve her notebook sonunda `spark.stop()` hücresini çalıştırın.

---

## 2. Çalıştırma Sırası

1. `notebooks/01_preprocessing_mapreduce.ipynb` → `data/processed/trips_clean.parquet` ve `zones_clean.parquet` üretir.
2. `notebooks/02_mllib_regression.ipynb` → `models/eta_best_model` regresyon modelini eğitir ve kaydeder.
3. `notebooks/03_structured_streaming.ipynb` → Kafka akışını dinler; ayrı terminalde `streaming/producer.py` başlatılır.
4. `notebooks/04_spark_sql.ipynb` → 1. aşamadan sonra herhangi bir sırada çalışır.
5. `notebooks/05_graphframes.ipynb` → 1. aşamadan sonra herhangi bir sırada çalışır.

### Canlı Streaming Demosu (Aşama 3)

```bash
# Konteyner içinden Kafka'ya canlı NYC taksi yolculuk akışı başlat
docker compose exec jupyter python streaming/producer.py --rate 40 --max-events 2000
```

---

## 3. Kullanılan Teknoloji ve Sürümler

| Bileşen | Sürüm | Açıklama |
|---|---|---|
| Apache Spark / PySpark | `3.5.8` | Scala 2.12, `local[*]` |
| GraphFrames | `0.12.3` | JVM: `io.graphframes:graphframes-spark3_2.12:0.12.3`, Python: `graphframes-py==0.12.3` |
| Spark-Kafka Connector | `3.5.8` | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8` |
| Apache Kafka | `4.3.2` | KRaft modu (ZooKeeper gerektirmez) |
| Python | `3.12` (Docker) | `jupyterlab==4.3.6`, `pandas==2.2.3`, `matplotlib==3.10.1` |
| Java | OpenJDK 17 | `openjdk-17-jre-headless` |

---

## 4. Proje Yapısı

```text
├── notebooks/                    5 zorunlu aşamanın Jupyter Notebook dosyaları
├── streaming/producer.py         Kafka'ya canlı JSON yolculuk akıtan producer
├── common/spark_config.py        Ortak SparkSession, sürüm ve yol yapılandırması
├── scripts/download_data.py      Resmi NYC TLC veri indirici + SHA-256 doğrulama
├── rapor/                        Kurulum ve aşama bazlı detaylı teknik raporlar + final raporu
├── Dockerfile, docker-compose.yml, requirements.txt
├── data/raw/                     Ham veri dosyaları (git'e eklenmez)
├── data/processed/               Aşama 1 temizlenmiş Parquet çıktıları
├── models/                       Aşama 2 eğitilmiş MLlib regresyon modeli
└── checkpoints/                  GraphFrames ve Streaming checkpoint dizinleri
```

---

## 5. Yönerge Eşleşme Tablosu

| Yönerge Maddesi | Proje Karşılığı |
|---|---|
| Veri yükleme, eksik/hatalı/tekrar temizliği, tip, filtre, özellik dönüşümü + önce/sonra etkileri | `notebooks/01_preprocessing_mapreduce.ipynb` |
| PySpark RDD (`map`, `flatMap`, `reduceByKey`) + Map/Reduce aşamaları açıklaması | `notebooks/01_preprocessing_mapreduce.ipynb` |
| Saf Spark MLlib modeli, özellik hazırlama, regresyon metrikleri (RMSE, MAE, $R^2$) ve yorum | `notebooks/02_mllib_regression.ipynb` |
| Producer → Message Broker (Kafka) → Spark Structured Streaming (filtre, dönüşüm, pencereleme, canlı pano) | `notebooks/03_structured_streaming.ipynb` + `streaming/producer.py` |
| Temporary View üzerinde en az 5 farklı Spark SQL sorgusu ve bulgular | `notebooks/04_spark_sql.ipynb` |
| GraphFrames düğüm/kenar tanımı + Degree, PageRank, Connected Components, Motif Finding | `notebooks/05_graphframes.ipynb` |
| Kurulum bilgileri, bağımlılıklar, sürümler ve 7 bölümlü proje raporu | `README.md`, `Dockerfile`, `rapor/` |
