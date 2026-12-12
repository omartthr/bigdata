# Rapor 01 – Aşama 1: Apache Spark ile Veri Ön İşleme ve MapReduce

> **Notebook:** [notebooks/01_preprocessing_mapreduce.ipynb](../notebooks/01_preprocessing_mapreduce.ipynb)  
> **Kullanılan Bileşenler:** Spark DataFrame API, Spark MLlib `StandardScaler`, PySpark **RDD API** (`map`, `flatMap`, `reduceByKey`, `reduce`)  
> **Toplam Çalışma Süresi:** `203.7 sn` (8 GB RAM ortamı, `SPARK_DRIVER_MEMORY=2g`)

---

## 1. Veri Ön İşleme (Data Preprocessing)

### 1.1 Ham Veri İncelemesi ve Tespit Edilen Veri Kalitesi Kusurları
Ocak 2024 NYC Sarı Taksi ham verisinde (**2,964,624 satır, 19 sütun**) şu kritik kusurlar tespit edilmiştir:

1. **Ortak Eksik (NULL) Blok:** Tam **140,162 satırda (%4.73)** beş sütun aynı anda `NULL` gelmektedir (`passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, `Airport_fee`).
2. **Fiziksel Olarak İmkânsız Aykırı Değerler:**
   - `trip_distance` maksimum **312,722.3 mil** (GPS hatası; standart sapmayı `225.46` mile şişirmektedir).
   - `trip_duration_min` minimum **-13.57 dk** (ters zaman damgası) ve maksimum **9,455.4 dk** (~6.5 gün açık unutulmuş taksimetre).
   - `fare_amount` minimum **-\$899.00** (iptal/iade kaydı) ve maksimum **\$5,000.00**.
   - `passenger_count` `0` ile `9` aralığında geçersiz değerler içermektedir.
3. **Tarih Dışı ve Bilinmeyen Bölge Kayıtları:** Ocak 2024 dışına sarkan **18 kayıt** ve geçerli NYC taksi bölgesi (1–263) dışında kalan (`Unknown/N/A` = 264, 265) **25,641 kayıt** tespit edilmiştir.

### 1.2 Adım Adım Temizlik Etki Tablosu

| Adım | Kalan Kayıt | Elenen Kayıt | Ham Veriye Oran (%) |
|---|---:|---:|---:|
| 0. Ham Veri (`yellow_tripdata_2024-01.parquet`) | 2,964,624 | 0 | 0.000% |
| 1. Tekrarlı (`duplicate`) temizliği | 2,964,624 | 0 | 0.000% |
| 2. Eksik (`NULL`) temel alanların temizliği + tip düzenleme | 2,824,462 | 140,162 | 4.728% |
| 3. Ocak 2024 tarih aralığı filtresi | 2,824,444 | 18 | 0.001% |
| 4. Süre / mesafe / ücret / hız / yolcu domain filtresi | 2,683,901 | 140,543 | 4.741% |
| 5. Geçerli NYC bölgeleri (1–263) Zone Lookup eşleştirmesi | **2,658,260** | 25,641 | 0.865% |

- **Toplam korunan temiz veri oranı:** **%89.67** (`2,658,260 / 2,964,624`)
- **Üretilen yeni sütunlar (Feature Engineering):** `trip_duration_min`, `avg_speed_mph`, `pickup_hour`, `pickup_dayofweek`, `is_weekend`, `pickup_day`, `tip_pct`, `PU_Borough`, `PU_Zone`, `DO_Borough`, `DO_Zone`, `payment_label`, `time_of_day`.

### 1.3 Temizlik Öncesi ve Sonrası İstatistiksel Karşılaştırma

| Değişken | Önce Ortalama ± Std | Önce Min / Max | Sonra Ortalama ± Std | Sonra Min / Medyan / Max |
|---|---|---|---|---|
| `trip_distance` (mil) | `3.65 ± 225.46` | `0.00 / 312,722.30` | **`3.19 ± 4.19`** | `0.10 / 1.68 / 53.82` |
| `fare_amount` (USD) | `18.18 ± 18.95` | `-899.00 / 5,000.00` | **`17.92 ± 15.75`** | `2.50 / 12.80 / 367.00` |
| `tip_amount` (USD) | `3.34 ± 3.90` | `-80.00 / 428.00` | **`3.48 ± 3.70`** | `0.00 / 2.85 / 422.70` |
| `total_amount` (USD) | `26.80 ± 23.39` | `-900.00 / 5,000.00` | **`26.91 ± 20.38`** | `4.50 / 20.00 / 453.55` |
| `trip_duration_min` (dk) | `15.61 ± 34.85` | `-13.57 / 9,455.40` | **`14.55 ± 10.95`** | `1.00 / 11.53 / 119.93` |
| `avg_speed_mph` (mph) | *(ham veride yok)* | — | **`11.44 ± 6.60`** | `1.00 / 9.63 / 78.05` |

### 1.4 Ölçekleme (`StandardScaler`) Etkisi
Sayısal sütunlara (`trip_distance`, `fare_amount`, `trip_duration_min`) Spark MLlib `VectorAssembler` + `StandardScaler(withMean=True, withStd=True)` uygulanarak ölçek farklılıklarının giderildiği (tüm özelliklerin **Ortalama ≈ 0.00, Std ≈ 1.00**) doğrulanmıştır.

Temiz veri sonraki tüm aşamaların ortak girdisi olarak `data/processed/trips_clean.parquet` ve `data/processed/zones_clean.parquet` yollarına kaydedilmiştir.

![Ön İşleme Etki Grafiği](figures/01_preprocessing_before_after.png)

---

## 2. PySpark RDD API ile MapReduce Uygulamaları

### 2.1 MapReduce-1: İlçe Bazlı Dağıtık Gelir ve Süre Analizi (`map` + `reduceByKey`)
- **Map:** Her kayıt `(PU_Borough, (1, total_amount, trip_duration_min, trip_distance))` anahtar–değer çiftine çevrilir.
- **Reduce (`reduceByKey`):** Aynı ilçeye ait tüm sayaç ve toplamlar düğümler arasında paralel toplanır; `mapValues` ile ortalamalar türetilir.
- **Çalışma Süresi:** `18.61 sn` | **DataFrame Doğrulaması:** `2,658,260` yolculuk ve **\$71,532,085.10** toplam gelir ile **%100 örtüştü**.

| İlçe (`PU_Borough`) | Yolculuk Sayısı | Toplam Gelir (USD) | Ort. Ücret (USD) | Ort. Süre (dk) | Ort. Mesafe (mil) |
|---|---:|---:|---:|---:|---:|
| **Manhattan** | 2,415,693 | \$54,360,767.38 | \$22.50 | 12.81 | 2.25 |
| **Queens** | 235,261 | \$16,952,280.90 | \$72.06 | 32.33 | 12.81 |
| **Brooklyn** | 6,660 | \$200,728.11 | \$30.14 | 17.41 | 4.27 |
| **Bronx** | 626 | \$16,409.33 | \$26.21 | 15.99 | 4.23 |
| **Staten Island** | 11 | \$815.78 | \$74.16 | 32.00 | 12.71 |
| **EWR (Newark)** | 9 | \$1,083.60 | \$120.40 | 30.80 | 15.43 |

**Yorum:** Yolculukların **%90.9'u Manhattan** çıkışlıdır; ancak **Queens** (JFK ve LaGuardia havalimanlarını barındırdığı için) yolculukların yalnızca **%8.85'ini** oluşturmasına rağmen yüksek ortalama mesafe (`12.81 mil`) ve ortalama ücret (`$72.06`) sayesinde **toplam gelirin %23.7'sini (\$16.95M)** üretmektedir.

### 2.2 MapReduce-2: Bölge Trafik Aktivitesi ve Net Akış (`flatMap` + `reduceByKey` + `reduce`)
- **FlatMap:** Her yolculuktan iki hareket olayı üretilir: `(PU_Zone, (1, 0))` (biniş) ve `(DO_Zone, (0, 1))` (iniş).
- **ReduceByKey:** Her bölge için toplam biniş ve iniş sayıları toplanır.
- **Reduce:** Tüm ağdaki toplam hareket sayısı `reduce()` ile tek skalerde birleştirilerek **`5,316,520 = 2 × 2,658,260`** eşitliği doğrulandı (`13.42 sn`).

| Sıra | Bölge (`Zone`) | Biniş | İniş | Toplam Hareket | Net Akış (Biniş − İniş) |
|---:|---|---:|---:|---:|---:|
| 1 | Upper East Side North | 127,142 | 132,939 | 260,081 | -5,797 |
| 2 | Upper East Side South | 134,592 | 122,166 | 256,758 | +12,426 |
| 3 | Midtown Center | 133,985 | 104,073 | 238,058 | +29,912 |
| 4 | Times Sq/Theatre District | 97,909 | 83,326 | 181,235 | +14,583 |
| 5 | Lincoln Square East | 96,985 | 83,265 | 180,250 | +13,720 |
| 6 | Midtown East | 100,524 | 79,143 | 179,667 | +21,381 |
| 7 | Upper West Side South | 80,817 | 82,597 | 163,414 | -1,780 |
| 8 | Penn Station/Madison Sq West | 98,493 | 59,068 | 157,561 | +39,425 |
| 9 | Murray Hill | 76,760 | 80,017 | 156,777 | -3,257 |
| 10 | **JFK Airport** | **129,319** | **23,781** | **153,100** | **+105,538** |

**Yorum:** **JFK Airport (+105,538)** ve **Penn Station (+39,425)** güçlü birer net yolcu *üreticisi* (şehre giriş kapısı) iken, **Upper East Side North (-5,797)** ve **Lenox Hill West (-9,203)** ağırlıklı konut bölgeleri oldukları için net yolcu *çekmektedir*.

![MapReduce Sonuç Grafiği](figures/01_mapreduce_borough_zones.png)
