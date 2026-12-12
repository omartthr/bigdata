# YMH421 – BÜYÜK VERİ ANALİTİĞİ DÖNEM PROJESİ RAPORU
## Apache Spark ile NYC Sarı Taksi Mobilite ve Yolculuk Süresi (ETA) Analitiği

**Ders:** YMH421 – Büyük Veri Analitiği  
**Öğretim Üyesi:** Dr. Öğr. Üyesi Ümit DEMİRBAĞA  
**Bölüm:** Yazılım Mühendisliği, Ankara Üniversitesi  
**Proje Ekibi:** 3 Kişi *(İsim – Öğrenci No bilgilerinizi buraya ekleyin)*

---

## 1. Giriş

Bu projenin amacı, **Apache Spark** ekosisteminin beş temel bileşenini (Spark Core/RDD, Spark MLlib, Spark Structured Streaming, Spark SQL ve GraphFrames) gerçek dünya ölçeğinde, uçtan uca bütünleşik bir büyük veri analitiği boru hattı (end-to-end data pipeline) üzerinde uygulamalı olarak geliştirmek ve değerlendirmektir.

Proje kapsamında New York City Taksi ve Limuzin Komisyonu'nun (**NYC TLC**) resmi Ocak 2024 Sarı Taksi yolculuk kayıtları (**2,964,624 yolculuk**) ile 265 taksi bölgesini tanımlayan **Taxi Zone Lookup** veri seti seçilmiştir. Beş zorunlu aşama tek bir mimari akışta birbirine bağlanmıştır:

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

## 2. Kullanılan Teknolojiler ve Çalışma Ortamı

Tüm ekip üyelerinin aynı yazılım sürümleriyle sorunsuz çalışabilmesi ve 8 GB RAM'li Windows ortamında Hadoop/Kafka uyumluluk sorunlarının ortadan kaldırılması için **Docker Compose** tabanlı konteyner mimarisi kurulmuştur (`Dockerfile`, `docker-compose.yml`).

| Bileşen | Sürüm | Kullanım Amacı |
|---|---|---|
| Apache Spark / PySpark | `3.5.8` (Scala 2.12) | Dağıtık veri işleme, RDD, DataFrame, SQL, MLlib, Streaming |
| GraphFrames | `0.12.3` (`graphframes-py` + JVM paketi) | PySpark uyumlu graf işleme (Aşama 5) |
| Spark-Kafka Connector | `spark-sql-kafka-0-10_2.12:3.5.8` | Structured Streaming – Kafka entegrasyonu (Aşama 3) |
| Apache Kafka | `4.3.2` (KRaft modu — ZooKeeper'sız) | Gerçek zamanlı mesajlaşma sistemi (Message Broker) |
| Python / JupyterLab | `3.12` / `4.3.6` | Etkileşimli geliştirme ve canlı sunum ortamı |
| Java Runtime | OpenJDK 17 (`jre-headless`) | Spark JVM çalışma zamanı |
| Docker Desktop (WSL 2) | Engine `29.10.1` | Konteyner orkestrasyonu (`kafka: 1g`, `jupyter: 3.5g`, `SPARK_DRIVER_MEMORY=2g`) |

> **Offline Hazırlık:** `Dockerfile` derleme aşamasında 15 adet JVM bağımlılığı (`59 MB`) önbelleğe alınmış; böylece sunum sırasında internet bağlantısı gerekmeden her Spark oturumu `~15–38 ms` içinde paketleri yükleyebilmektedir. Detaylı kurulum adımları [00_kurulum_ve_mimari.md](00_kurulum_ve_mimari.md) dosyasında belgelenmiştir.

---

## 3. Veri Setleri

Veriler resmi NYC TLC açık veri deposundan [scripts/download_data.py](../scripts/download_data.py) betiğiyle indirilmiş ve SHA-256 özetiyle doğrulanmıştır:

1. **`yellow_tripdata_2024-01.parquet`** (`47.65 MB`, **2,964,624 satır, 19 sütun**):
   - Biniş/iniş zaman damgaları (`tpep_pickup_datetime`, `tpep_dropoff_datetime`), biniş/iniş bölge kimlikleri (`PULocationID`, `DOLocationID`), mesafe (`trip_distance`), yolcu sayısı, tarife kodu (`RatecodeID`), ödeme tipi (`payment_type`) ve ücret kırılımlarını (`fare_amount`, `tip_amount`, `total_amount` vb.) içerir.
2. **`taxi_zone_lookup.csv`** (`0.01 MB`, **265 satır, 4 sütun**):
   - Her `LocationID` için ilçe (`Borough`), mahalle/bölge (`Zone`) ve hizmet bölgesi (`service_zone`) bilgisini sağlar.

---

## 4. Uygulama Aşamaları

### 4.1 Aşama 1 – Veri Ön İşleme ve MapReduce (`notebooks/01_preprocessing_mapreduce.ipynb`)
- **Ön İşleme:** `dropDuplicates()` kontrolü, 140,162 satırlık ortak `NULL` bloğunun temizlenmesi, tip dönüşümleri (`IntegerType`), Ocak 2024 tarih filtresi, özellik mühendisliği (`trip_duration_min`, `avg_speed_mph`, `pickup_hour`, `pickup_dayofweek`, `is_weekend`, `tip_pct`, `time_of_day`, `payment_label`), fiziksel domain filtreleri (süre 1–120 dk, mesafe 0.1–100 mil, ücret \$2.5–\$500, hız 1–80 mph, yolcu 1–6), Zone Lookup `broadcast` JOIN ve `StandardScaler` ölçekleme doğrulaması yapılmıştır. Temiz veri (**2,658,260 satır — %89.67**) `data/processed/` altına Parquet olarak kaydedilmiştir.
- **RDD MapReduce:**
  - *MapReduce-1 (`map` + `reduceByKey`):* Her kayıt `(PU_Borough, (1, total_amount, duration, distance))` çiftine dönüştürülüp paralel indirgenerek ilçe bazlı toplam gelir ve ortalamalar hesaplandı (`18.61 sn`, DataFrame ile %100 doğrulamalı).
  - *MapReduce-2 (`flatMap` + `reduceByKey` + `reduce`):* Her yolculuktan biniş ve iniş olmak üzere 2 olay üretilerek 263 bölgenin toplam hareketi ve net akışı (`Biniş - İniş`) hesaplandı; `reduce()` ile `5,316,520 = 2 × 2,658,260` toplamı doğrulandı (`13.42 sn`).

### 4.2 Aşama 2 – Spark MLlib ile Makine Öğrenmesi (`notebooks/02_mllib_regression.ipynb`)
- **Hedef:** Yolculuk süresi tahmini (`trip_duration_min` — **Regresyon**). Veri sızıntısını (data leakage) önlemek için yalnızca yolculuk başlangıcında bilinen 8 sayısal ve 4 kategorik özellik kullanılmıştır.
- **Zamansal Bölme:** 1–24 Ocak eğitim (`506,253` örneklem), 25–31 Ocak test (**`637,501`** hiç görülmemiş yolculuk).
- **Saf Spark MLlib Pipeline:** `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `StandardScaler` arkasına **`LinearRegression`**, **`RandomForestRegressor`** ve **`GBTRegressor`** bağlanarak `RegressionEvaluator` (**RMSE, MAE, $R^2$**) ile kıyaslanmıştır (*scikit-learn* kullanılmamıştır). Kazanan **`GBTRegressor`** `models/eta_best_model` olarak kaydedilmiştir.

### 4.3 Aşama 3 – Spark Structured Streaming ve Apache Kafka (`notebooks/03_structured_streaming.ipynb`, `streaming/producer.py`)
- Eski DStream API yerine **Spark Structured Streaming** kullanılmıştır.
- `streaming/producer.py`, 25–31 Ocak test yolculuklarını saniyede 50 mesaj hızla Kafka `nyc-taxi-trips` topic'ine JSON olarak gönderir.
- Structured Streaming, `from_json()` ile veriyi ayrıştırır, `zones_clean.parquet` ile **Stream-Static JOIN** yapar, Aşama 2 `GBTRegressor` modeliyle **gerçek zamanlı ETA tahmini** üretir ve iki eşzamanlı sorgu çalıştırır:
  1. `windowed_borough_stats`: 30 saniyelik zaman penceresi (windowing) × İlçe toplulaştırması (`complete` mode)
  2. `live_alerts`: `delay_min >= 10 dk` veya `total_amount >= $75` canlı anomali filtresi (`append` mode)

### 4.4 Aşama 4 – Spark SQL ile Veri Sorgulama ve Analizi (`notebooks/04_spark_sql.ipynb`)
- `trips` ve `zones` Temporary View'ları oluşturularak `SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, çift `INNER JOIN`, `WITH` (CTE), `CASE WHEN`, `PERCENTILE_APPROX` ve Window Functions (`ROW_NUMBER() OVER`, `SUM() OVER`) içeren **6 analitik sorgu** geliştirilmiştir.

### 4.5 Aşama 5 – GraphFrames ile Graf Tabanlı Veri İşleme (`notebooks/05_graphframes.ipynb`)
- Scala tabanlı GraphX yerine PySpark uyumlu **GraphFrames (`0.12.3`)** ile 263 taksi bölgesi (düğüm) ve 14,951 yönlü yolculuk akışı (kenar) modellenmiştir.
- **Degree Analysis**, **PageRank**, **Connected Components**, **Strongly Connected Components** ve **Motif Finding** (`a <-> b` karşılıklı çiftler ve `a -> b -> c` 3'lü aktarma zincirleri) çalıştırılmıştır.

---

## 5. Deneysel Sonuçlar ve Değerlendirme

### 5.1 Ön İşleme ve MapReduce Bulguları (Aşama 1)
- Ham verideki ekstrem kusurlar (`312,722.3 mil` GPS hatası, `-$899` ücret, `-13.57 dk` ve `9,455.4 dk` süre) temizlenerek `trip_distance` standart sapması `225.46` milden **`4.19` mile** çekilmiştir.
- Toplam temiz ciro **\$71,532,085.10**'dır. Manhattan hacmin **%90.9'unu** (`2,415,693` yolculuk, `\$54.36M`) oluştururken, Queens havalimanları sayesinde yalnızca **%8.85** hacimle gelirin **%23.7'sini** (`\$16.95M`, ort. `\$72.06`) üretmektedir.
- Net akışta **JFK Airport (+105,538)** ve **Penn Station (+39,425)** şehrin en büyük yolcu üreticileridir.

![Ön İşleme Etki Grafiği](figures/01_preprocessing_before_after.png)
![MapReduce Grafiği](figures/01_mapreduce_borough_zones.png)

### 5.2 Spark MLlib Regresyon Sonuçları (Aşama 2 — 637,501 Test Yolculuğu)

| Model | RMSE (dk) | MAE (dk) | $R^2$ | Eğitim Süresi (sn) |
|---|---:|---:|---:|---:|
| **`GBTRegressor` (Kazanan)** | **4.789** | **3.162** | **0.8053** | 60.7 |
| `RandomForestRegressor` | 5.087 | 3.376 | 0.7803 | 40.9 |
| `LinearRegression` | 6.000 | 4.157 | 0.6943 | 17.7 |

- `GBTRegressor`, doğrusal modele kıyasla RMSE'yi **%20.2**, MAE'yi **%23.9** iyileştirmiştir. Gece akıcı trafikte (`02:00–04:00`) MAE **2.22–2.34 dk**'ya düşerken, iş saatleri trafiğinde (`09:00–13:00`) **3.51–3.69 dk**'ya yükselmektedir.

![Spark MLlib Regresyon Sonuçları](figures/02_mllib_regression_results.png)

### 5.3 Gerçek Zamanlı Akış Sonuçları (Aşama 3)
- Kafka üzerinden gönderilen **1,200** test yolculuğunun **%100'ü kayıpsız** işlenmiş ve canlı skorlanmıştır.
- Toplam **98 canlı alarm (%8.17)** üretilmiştir: `58` Yüksek Ücret (`>=$75`, ort. `\$90.29`), `31` Trafik Gecikmesi (`>=10 dk`, ort. `+15.30 dk`) ve `9` Çift Alarm (ort. `+16.71 dk` gecikme ve `\$91.43` tutar).
- Manhattan'da ortalama canlı ETA sapması yalnızca **`+0.95 dk`** iken Queens (havalimanı bağlantıları) için **`+6.67 dk`** olarak gözlemlenmiştir.

![Structured Streaming Sonuçları](figures/03_streaming_results.png)

### 5.4 Spark SQL Analitik Bulguları (Aşama 4)
- **Saatlik trafik:** Talep `18:00`'de zirve yaparken (`193,136` yolculuk), hız `05:00`'teki `19.92 mph`'ten `17:00`'de **`9.83 mph`**'e (%50.7 düşüş) gerilemektedir.
- **Havalimanı ekonomisi:** JFK, LaGuardia ve Newark toplam yolculukların yalnızca **%9.94'ünü** oluştururken **toplam cironun %28.07'sini (\$20.08M)** üretmektedir. En kârlı tek koridor `JFK → Times Sq` (`\$534,119`) olmuştur.
- **Ödeme davranışı:** Kredi kartı payı **%83.54** (ort. bahşiş **%25.80 / \$4.16**); nakit ödemelerde taksimetre bahşişi `\$0.00` kaydedilir.
- **Hafta içi vs Hafta sonu:** En yavaş dilim Hafta İçi Öğle (`9.74 mph`), en hızlı dilim Hafta Sonu Sabah (`15.40 mph`) olarak bulunmuştur.

![Spark SQL Grafikleri](figures/04_spark_sql_insights.png)

### 5.5 GraphFrames Mobilite Ağı Bulguları (Aşama 5)
- **Derece Liderleri:** JFK (`outDegree=255/262`, `degree=410`) ve LaGuardia (`outDegree=253`, `degree=369`) şehrin neredeyse her bölgesine yolcu dağıtan süper-hub'lardır.
- **PageRank Liderleri:** East Village (`5.14`), Morningside Heights (`4.38`), JFK Airport (`4.08`), East Harlem North (`3.62`). Manhattan toplam ağ merkeziliğinin **%57.8'ini** oluşturur.
- **Bağlı Bileşenler:** Tam grafta `260/263` bölge tek ana bileşendedir; araç trafiğine kapalı 3 bölge (`103, 104, 110`) izole çıkmıştır. Ana koridor alt grafında (`>=100` yolculuk) güçlü bağlı çekirdek (SCC) **64 bölgeden** (`58` Manhattan + `6` Queens) oluşmaktadır.
- **Motifler:** `1,015` karşılıklı çift arasında lider **Upper East Side North ↔ South** (`39,508` yolculuk); `165` ağır 3'lü zincir arasında lider **`Midtown Center → Upper East Side South → Upper East Side North`** (`30,879` yolculuk) olmuştur.

![GraphFrames Mobilite Ağı](figures/05_graphframes_network.png)

---

## 6. Sonuç, Karşılaşılan Teknik Problemler ve Kazanımlar

### Karşılaşılan Teknik Problemler ve Çözümler
1. **8 GB RAM Bellek Yönetimi:** Varsayılan Spark (`200` shuffle partition) ve sınırsız Kafka heap ayarları 8 GB RAM'li makinelerde bellek baskısı yaratmaktadır. `KAFKA_HEAP_OPTS="-Xmx512M -Xms256M"`, `SPARK_DRIVER_MEMORY=2g`, `spark.sql.shuffle.partitions=8` ve her notebook sonunda `spark.stop()` disiplini ile tüm 5 aşama sıfır `OutOfMemoryError` ile çalıştırılmıştır.
2. **Windows Docker Kurulumu & PATH Güncellemesi:** Docker Desktop ilk kurulumunda açık oturumun `PATH` değişkeninde `docker-credential-desktop` eksikliği nedeniyle build uyarısı alınmış; `PATH` güncellenerek giderilmiştir.
3. **Kafka Topic Ön-Oluşturma (`UnknownTopicOrPartitionException`):** Structured Streaming sorguları producer'dan önce başlatıldığında topic henüz oluşmadığı için hata alınmış; `03_structured_streaming.ipynb` içine `KafkaAdminClient` ile otomatik topic oluşturma adımı eklenerek sunum güvenliği sağlanmıştır.
4. **GraphFrames Checkpoint Gereksinimi:** `connectedComponents()` algoritması iteratif DAG büyümesini kesmek için checkpoint dizini zorunlu kıldığından `spark_config.py` içinde `enable_checkpoint=True` parametresi tanımlanmıştır.

### Genel Kazanımlar
Bu proje ile 2.96 milyon kayıtlık gerçek büyük veri üzerinde Spark'ın tüm temel bileşenlerinin (RDD, DataFrame, MLlib, Structured Streaming + Kafka, Spark SQL, GraphFrames) tek bir bütünleşik mimaride nasıl çalıştırılacağı, bellek/partition optimizasyonu, veri sızıntısının önlenmesi ve gerçek zamanlı model servis etme (online scoring) pratikleri uygulamalı olarak kazanılmıştır.

---

## 7. Kaynakça

1. New York City Taxi & Limousine Commission (TLC). *TLC Trip Record Data (Yellow Taxi — January 2024 & Taxi Zone Lookup).* https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
2. Apache Spark 3.5.8 Official Documentation (RDD Programming Guide, Spark SQL, MLlib, Structured Streaming + Kafka Integration). https://spark.apache.org/docs/3.5.8/
3. GraphFrames User Guide (`0.12.3`). https://graphframes.io/
4. Apache Kafka 4.3 Documentation (KRaft Mode). https://kafka.apache.org/documentation/
5. Ankara Üniversitesi Yazılım Mühendisliği, *YMH421 – Büyük Veri Analitiği Dönem Projesi Yönergesi*, Dr. Öğr. Üyesi Ümit Demirbağa.

---

## Ek: 3 Kişilik Canlı Jupyter Sunum Akışı ve Olası Teknik Sorular

### Sunum İş Bölümü (~12–15 dk)
- **Üye 1 (Altyapı + Aşama 1 + Aşama 4):** Docker mimarisini, 2.96M ham verideki kusurları (`312,722` mil GPS hatası, `140,162` ortak NULL), RDD `map`/`flatMap`/`reduceByKey` farkını ve Spark SQL'deki havalimanı ciro / saatlik hız bulgularını gösterir.
- **Üye 2 (Aşama 2 + Aşama 5):** Veri sızıntısını nasıl önlediklerini, zamansal bölmeyi (1–24 vs 25–31 Ocak), saf Spark MLlib'de `LinearRegression` vs `RF` vs `GBT` (`RMSE 6.00 -> 4.79 dk, R2 0.805`) farkını ve GraphFrames'te JFK/LGA hub'larını, PageRank'i, izole 3 adayı ve motifleri anlatır.
- **Üye 3 (Aşama 3 Canlı Demo + Genel Değerlendirme):** JupyterLab'de `03_structured_streaming.ipynb` sorgularını başlatır, yan terminalde `docker compose exec jupyter python streaming/producer.py --rate 40 --max-events 2000` komutunu çalıştırır ve 5 saniyede bir yenilenen Canlı Pano üzerinde Aşama 2 modeliyle yapılan anlık tahminleri & gecikme alarmlarını canlı gösterir.

### Hocanın Sorabileceği 5 Kritik Soru ve Kısa Cevapları
1. **Neden eski Spark Streaming (DStream) yerine Structured Streaming kullandınız?**
   *Cevap:* DStream RDD tabanlı legacy bir API'dir; Structured Streaming ise Catalyst optimizatörlü DataFrame/SQL motoru üzerinde çalışır, event-time windowing, watermark, stream-static JOIN ve doğrudan MLlib `PipelineModel.transform()` desteği sunar.
2. **Neden GraphX yerine GraphFrames?**
   *Cevap:* GraphX yalnızca Scala API sunar, PySpark desteği yoktur. GraphFrames DataFrame tabanlıdır, PySpark ile tam uyumludur ve Motif Finding (`find()`) gibi üst düzey sorgular sunar.
3. **Aşama 2'de `fare_amount` veya `avg_speed_mph` neden özellik değil?**
   *Cevap:* Bunlar yolculuk *bittikten sonra* ortaya çıkan bilgilerdir; modele verilselerdi veri sızıntısı (data leakage) olurdu ve gerçek zamanlı ETA tahmini yapılamazdı.
4. **`map()` ile `flatMap()` arasındaki farkı kendi projenizden anlatın.**
   *Cevap:* MapReduce-1'de `map()` 1 yolculuktan 1 ilçe kaydı (1→1) üretti; MapReduce-2'de `flatMap()` 1 yolculuktan hem biniş hem iniş olmak üzere 2 bölge olayı (1→N) üretti, `reduce()` ile toplamın `2 × N` olduğu doğrulandı.
5. **Nakit ödemelerde bahşiş neden `0.00` çıktı?**
   *Cevap:* NYC TLC taksimetreleri yalnızca kredi kartıyla girilen bahşişleri dijital olarak kaydeder, elden verilen nakit bahşişler kayıt dışı kaldığı için veri setinde 0 görünür.
