# Rapor 00 – Kurulum, Çalışma Ortamı ve Sistem Mimarisi

> **Ders:** YMH421 – Büyük Veri Analitiği (Ankara Üniversitesi, Yazılım Mühendisliği)  
> **Proje Konusu:** Apache Spark ile NYC Sarı Taksi Mobilite ve Yolculuk Süresi (ETA) Analitiği  
> **Ekip:** 3 Kişi  
> **Hedef Donanım Profili:** Windows (WSL 2) + Docker Desktop, **8 GB RAM**

---

## 1. Proje Mimarisinin Özeti

Proje, yönergedeki 5 zorunlu aşamayı birbirinden kopuk örnekler yerine **tek bir bütünleşik veri boru hattı (end-to-end pipeline)** üzerinde yürütür:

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

---

## 2. Veri Setleri ve Doğrulama Sonuçları

Tüm veriler resmi **NYC Taxi & Limousine Commission (TLC)** açık veri kaynağından [scripts/download_data.py](../scripts/download_data.py) betiği ile indirilmiş ve SHA-256 bütünlük doğrulaması yapılmıştır:

| Dosya | Kaynak / Açıklama | Boyut | Satır / Sütun | SHA-256 Özeti |
|---|---|---|---|---|
| `data/raw/yellow_tripdata_2024-01.parquet` | NYC TLC Yellow Taxi Trip Records (Ocak 2024) | 47.65 MB | **2,964,624 satır**, 19 sütun | `c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510` |
| `data/raw/taxi_zone_lookup.csv` | NYC TLC Taxi Zone Lookup (Bölge & İlçe eşleme) | 0.01 MB | **265 satır**, 4 sütun | `1a99e105092230f8620f301edcca7f80d3080642ff404d28ed957d3fa222c8ed` |

### Ham Veri Sütun Yapısı (`yellow_tripdata_2024-01.parquet`)
`VendorID (int)`, `tpep_pickup_datetime (timestamp_ntz)`, `tpep_dropoff_datetime (timestamp_ntz)`, `passenger_count (bigint)`, `trip_distance (double)`, `RatecodeID (bigint)`, `store_and_fwd_flag (string)`, `PULocationID (int)`, `DOLocationID (int)`, `payment_type (bigint)`, `fare_amount (double)`, `extra (double)`, `mta_tax (double)`, `tip_amount (double)`, `tolls_amount (double)`, `improvement_surcharge (double)`, `total_amount (double)`, `congestion_surcharge (double)`, `Airport_fee (double)`.

---

## 3. Kurulum Adımları (Windows + WSL 2 + Docker Desktop)

Windows üzerinde Apache Spark + Hadoop `winutils` + Apache Kafka + GraphFrames uyumluluk sorunlarını önlemek ve 3 ekip üyesinde aynı ortamı garantilemek için **Docker Compose** mimarisi seçilmiştir.

### Yapılan Kurulum Adımları
1. **WSL 2 Kurulumu:** Yönetici PowerShell üzerinden `wsl --install --no-distribution` komutuyla Windows Subsystem for Linux (v3.0.5) çekirdeği kuruldu ve bilgisayar yeniden başlatıldı.
2. **Docker Desktop Kurulumu:** Docker Desktop for Windows kuruldu (`Docker Engine 29.10.1`, WSL 2 backend aktif).
3. **Proje Altyapısının Oluşturulması:**
   - [Dockerfile](../Dockerfile): `python:3.12-slim-bookworm` taban imajı üzerine `openjdk-17-jre-headless` ve [requirements.txt](../requirements.txt) paketleri kuruldu.
   - **Offline Ön-Isıtma (Warmup):** `Dockerfile` build aşamasında `create_spark_session('warmup')` çalıştırılarak **15 adet JVM bağımlılığı (59 MB — GraphFrames ve Spark-Kafka Connector)** imaj içine önceden önbelleğe alındı (`/root/.ivy2/cache`). Böylece sunum sırasında internet bağlantısı kesilse dahi sistem sıfır bekleme ile (38 ms Ivy cache yüklemesi) çalışmaktadır.
   - [docker-compose.yml](../docker-compose.yml): İki konteynerli servis mimarisi kuruldu:
     - `nyc-taxi-kafka` (`apache/kafka:4.3.2`, **KRaft modu** — ZooKeeper gerektirmez, `healthcheck` aktif)
     - `nyc-taxi-jupyter` (`ymh421-nyc-taxi-spark:latest`, JupyterLab port `8888`, Spark UI portları `4040–4045`)
4. **Konteynerlerin Başlatılması:** `docker compose up -d --build` ile imaj 4 dakika 20 saniyede derlenip her iki servis başarıyla ayağa kaldırıldı.

---

## 4. 8 GB RAM Optimizasyon Ayarları

Bilgisayarın 8 GB RAM kapasitesinde `OutOfMemoryError` yaşanmaması için şu bellek sınırları uygulanmıştır:

| Bileşen | Ayar | Değer | Gerekçe |
|---|---|---|---|
| Kafka Konteyneri | `mem_limit` / `KAFKA_HEAP_OPTS` | `1g` / `-Xmx512M -Xms256M` | Broker'ın gereksiz RAM tüketmesini engeller |
| Jupyter + Spark Konteyneri | `mem_limit` | `3500m` | Windows + tarayıcı için ~3.5 GB güvenli alan bırakır |
| Spark Driver Belleği | `SPARK_DRIVER_MEMORY` | `2g` | 2.96M satırlık veri ve MLlib eğitimi için yeterli ve kararlı |
| Shuffle Bölümleri | `spark.sql.shuffle.partitions` | `8` | Varsayılan 200 partition yerine küçük görev yükü ve hızlı shuffle |
| Oturum Disiplini | `spark.stop()` | Notebook sonunda zorunlu | Aynı anda tek notebook çalışarak bellek temizlenir |

---

## 5. Kullanılan Teknoloji ve Sürümler

| Teknoloji | Sürüm | Görevi |
|---|---|---|
| Docker Engine | `29.10.1` | Konteyner orkestrasyonu |
| Apache Spark / PySpark | `3.5.8` (Scala 2.12) | Ana dağıtık veri işleme motoru |
| GraphFrames | `0.12.3` (`graphframes-py` + `io.graphframes:graphframes-spark3_2.12:0.12.3`) | Graf tabanlı veri işleme (Aşama 5) |
| Spark-Kafka Connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8` | Structured Streaming – Kafka entegrasyonu (Aşama 3) |
| Apache Kafka | `4.3.2` (KRaft) | Gerçek zamanlı mesajlaşma sistemi (Message Broker) |
| Python (Konteyner) | `3.12` | PySpark, JupyterLab (`4.3.6`), Pandas (`2.2.3`), Matplotlib (`3.10.1`) |
| Java | OpenJDK 17 (`jre-headless`) | Spark JVM çalışma zamanı |

---

## 6. Karşılaşılan Teknik Sorunlar ve Çözümleri

1. **Docker Kurulum Sonrası PATH Yenilenmemesi (`docker-credential-desktop` hatası):**
   - *Sorun:* Docker Desktop yeni kurulduğu için açık olan terminal oturumunun `PATH` ortam değişkeninde `C:\Program Files\Docker\Docker\resources\bin` henüz tanımlı değildi; build aşamasında `docker-credential-desktop` bulunamadı hatası alındı.
   - *Çözüm:* `PATH` değişkenine Docker `bin` dizini eklendi (yeni terminal açıldığında Windows bunu otomatik tanır) ve build ilk denemede hatasız tamamlandı.

---

## 7. Ortam Doğrulama (Smoke Test) Sonuçları

Konteynerler ayağa kalktıktan sonra `nyc-taxi-jupyter` içinde uçtan uca doğrulama testi çalıştırılmış ve tüm bileşenler **BAŞARILI** olarak doğrulanmıştır:

- **Konteyner Durumu:** `nyc-taxi-kafka` (`Up, healthy`), `nyc-taxi-jupyter` (`Up`)
- **JupyterLab API (`http://localhost:8888/api`):** HTTP `200 OK` (`version 2.21.2`)
- **SparkSession:** `3.5.8` başlatıldı, 15 JVM paketi önbellekten `38 ms` içinde yüklendi
- **Ham Veri Okuma:** `2,964,624` yolculuk satırı ve `265` bölge satırı hatasız okundu
- **GraphFrames Testi:** Örnek düğüm/kenar grafı (`GraphFrame`) hatasız oluşturuldu
- **Kafka Bağlantısı:** `KafkaAdminClient('kafka:9092')` broker'a başarıyla bağlandı
