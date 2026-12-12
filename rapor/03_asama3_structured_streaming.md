# Rapor 03 – Aşama 3: Spark Structured Streaming ve Apache Kafka ile Gerçek Zamanlı Veri İşleme

> **Notebook & Producer:** [notebooks/03_structured_streaming.ipynb](../notebooks/03_structured_streaming.ipynb) | [streaming/producer.py](../streaming/producer.py)  
> **Kullanılan Bileşenler:** **Apache Spark Structured Streaming** (`readStream`, `from_json`, `withWatermark`, `window`, `writeStream`), **Apache Kafka 4.3.2 (KRaft)**, Aşama 2 `GBTRegressor` (`PipelineModel`)  
> **Toplam Test Süresi:** `71.0 sn` (Producer `24.0 sn` içinde `1,200` olay gönderdi; Spark tüm `1,200` olayı kayıpsız işledi)

---

## 1. Gerçek Zamanlı Veri Akışı Mimarisi

Yönergede zorunlu tutulduğu üzere eski nesil RDD tabanlı **DStream** yerine, DataFrame ve Spark SQL motoru üzerine kurulu **Spark Structured Streaming** kullanılmıştır.

```text
streaming/producer.py (25-31 Ocak test yolculukları, 50 msg/sn)
        │  JSON mesajları (key=PULocationID)
        ▼
Apache Kafka 4.3.2 KRaft ("nyc-taxi-trips", 3 partition)
        │  spark.readStream.format("kafka")
        ▼
Spark Structured Streaming (5 sn micro-batch trigger)
   ├── 1. Dönüştürme: from_json(StructType) + event_time (Timestamp)
   ├── 2. Stream-Static JOIN: broadcast(zones_clean.parquet) ile PU/DO İlçe & Bölge ekleme
   ├── 3. Canlı MLlib Skorlama: models/eta_best_model ile anlık ETA tahmini & delay_min
   ├── 4. Sorgu A (Toplulaştırma): 30 sn pencere (windowing) × PU_Borough (complete mode)
   └── 5. Sorgu B (Filtreleme): Gecikme >= 10 dk veya Ücret >= $75 canlı alarmları (append mode)
```

---

## 2. Doğrulama Testi Sonuçları (1,200 Canlı Olay)

Uçtan uca canlı testte `streaming/producer.py`, Aşama 2 modelinin eğitimde hiç görmediği **25–31 Ocak** test haftasından **1,200 yolculuğu** `50.0 msg/sn` hızında Kafka'ya gönderdi. Spark Structured Streaming tüm **1,200 olayı (%100 kayıpsız)** 5 saniyelik micro-batch'ler halinde okuyup canlı skorladı.

### 2.1 İlçe Bazlı Canlı Toplulaştırma Özeti (`windowed_borough_stats`)

| İlçe (`PU_Borough`) | Canlı Yolculuk | Toplam Ciro (USD) | Ort. Gerçek Süre (dk) | Ort. Canlı ETA Tahmini (dk) | Ort. Gecikme (dk) |
|---|---:|---:|---:|---:|---:|
| **Manhattan** | 1,108 | \$25,081.13 | 12.59 | 11.64 | +0.95 |
| **Queens** | 91 | \$6,505.93 | 47.50 | 40.83 | +6.67 |
| **Brooklyn** | 1 | \$7.30 | 4.57 | 4.03 | +0.54 |
| **Toplam** | **1,200** | **\$31,594.36** | — | — | — |

### 2.2 Gerçek Zamanlı Anomali / Alarm Filtresi Özeti (`live_alerts`)

Toplam **98 canlı alarm** üretilmiştir (**alarm oranı: %8.17**):

| Alarm Türü | Alarm Sayısı | Ort. Gecikme (dk) | Ort. Toplam Tutar (USD) |
|---|---:|---:|---:|
| **YÜKSEK ÜCRET (>=\$75)** | 58 | +0.71 | \$90.29 |
| **TRAFİK GECİKMESİ (>=10 dk)** | 31 | +15.30 | \$43.12 |
| **GECİKME + YÜKSEK ÜCRET** | 9 | +16.71 | \$91.43 |

**Yorum:**
- Manhattan'da canlı ETA tahminleri gerçek sürelerle ortalama **0.95 dk** gibi çok dar bir sapmayla örtüşmektedir.
- Queens çıkışlı (JFK/LaGuardia) yolculuklarda ortalama gecikmenin **+6.67 dk** olması ve çift alarmlı (`GECİKME + YÜKSEK ÜCRET`) 9 yolculuğun ortalama **+16.71 dk gecikme ve \$91.43 tutar** göstermesi, havalimanı bağlantılarında canlı trafik izlemenin operasyonel değerini ortaya koymaktadır.

![Structured Streaming Sonuçları](figures/03_streaming_results.png)

---

## 3. Karşılaşılan Teknik Sorun ve Çözümü

- **Sorun:** İlk testte Spark Structured Streaming sorguları producer'dan önce başlatıldığında, henüz Kafka üzerinde `nyc-taxi-trips` topic'i oluşturulmadığı için `UnknownTopicOrPartitionException` hatası oluştu.
- **Çözüm:** `03_structured_streaming.ipynb` içine `KafkaAdminClient` ile topic ön-kontrolü eklendi (`create_topics`, zaten varsa `TopicAlreadyExistsError` yakalanır). Bu sayede sunum sırasında notebook producer'dan önce güvenle başlatılabilir.

---

## 4. Canlı Sunumda Çalıştırma Komutu

1. JupyterLab'de `notebooks/03_structured_streaming.ipynb` açılır ve **"4. Canlı Pano"** hücresine kadar çalıştırılır.
2. Ayrı terminalde producer başlatılır:
   ```bash
   docker compose exec jupyter python streaming/producer.py --rate 40 --max-events 2000
   ```
3. **Canlı Pano** hücresi çalıştırılarak 5 saniyede bir güncellenen pencere tabloları ve anlık alarmlar canlı olarak izlenir.
