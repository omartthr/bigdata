# Rapor 02 – Aşama 2: Spark MLlib ile Makine Öğrenmesi (Yolculuk Süresi Regresyonu)

> **Notebook:** [notebooks/02_mllib_regression.ipynb](../notebooks/02_mllib_regression.ipynb)  
> **Kullanılan Bileşenler:** Saf **Spark MLlib** (`Pipeline`, `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, `StandardScaler`, `LinearRegression`, `RandomForestRegressor`, `GBTRegressor`, `RegressionEvaluator`) — *scikit-learn kullanılmamıştır*  
> **Toplam Çalışma Süresi:** `255.0 sn`  
> **Kaydedilen Model:** `models/eta_best_model` (`GBTRegressor` tam `PipelineModel`)

---

## 1. Problem Tanımı ve Veri Sızıntısının (Data Leakage) Önlenmesi

- **Hedef Değişken (Label):** `trip_duration_min` — Bir NYC sarı taksi yolculuğunun toplam süresinin dakika cinsinden tahmini (**ETA Regresyonu**).
- **Veri Sızıntısı Kontrolü:** Yalnızca yolculuk **başlamadan önce** bilinen özellikler modele verilmiştir:
  - *Sayısal özellikler (8):* `trip_distance`, `passenger_count`, `pickup_hour`, `pickup_dayofweek`, `is_weekend`, `is_airport` (JFK/LGA/EWR bayrağı), `same_borough`, `same_zone`.
  - *Kategorik özellikler (4 — `StringIndexer` + `OneHotEncoder`):* `PU_Borough`, `DO_Borough`, `time_of_day`, `rate_code_str`.
  - Yolculuk sonunda oluşan `fare_amount`, `total_amount`, `tip_amount`, `avg_speed_mph` sütunları **kesinlikle dışarıda bırakılmıştır**.
- **Zamansal Bölme (Temporal Split — Gerçek Üretim Senaryosu):**
  - **Eğitim Seti (1–24 Ocak 2024):** `2,020,759` yolculuk *(8 GB RAM'de 3 modelin hızlı ve adil kıyaslanması için deterministik %25 örneklem = `506,253` yolculuk üzerinde eğitim)*
  - **Test Seti (25–31 Ocak 2024 — Gelecek Hafta):** Tam **`637,501`** yolculuk üzerinde değerlendirme. *(Aşama 3 canlı Kafka akışı da bu hiç görülmemiş test haftasından beslenmektedir.)*

---

## 2. Spark MLlib Model Karşılaştırma Sonuçları

Aynı 10 aşamalı ön işleme pipeline'ı (`StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `StandardScaler`) arkasına bağlanan üç Spark MLlib regresyon algoritmasının **637,501** test yolculuğu üzerindeki performansı:

| Sıra | Spark MLlib Algoritması | RMSE (dk) | MAE (dk) | $R^2$ | Eğitim Süresi (sn) |
|---:|---|---:|---:|---:|---:|
| **1 (Kazanan)** | **`GBTRegressor`** (`maxIter=35, maxDepth=6`) | **4.789** | **3.162** | **0.8053** | 60.7 |
| 2 | `RandomForestRegressor` (`numTrees=30, maxDepth=8`) | 5.087 | 3.376 | 0.7803 | 40.9 |
| 3 | `LinearRegression` (`regParam=0.1`, L2) | 6.000 | 4.157 | 0.6943 | 17.7 |

### Teknik Değerlendirme
1. **Doğrusal Olmayan Trafik İlişkisi:** `LinearRegression` mesafe ile süre arasındaki doğrusal ilişkiyi yakalayarak $R^2 = 0.6943$ elde etmiş; ancak Manhattan yoğun saat trafiği ile havalimanı otoyol hızları arasındaki doğrusal olmayan etkileşimleri çözemediği için RMSE `6.000 dk`'da kalmıştır.
2. **Ağaç Topluluklarının Üstünlüğü:** `RandomForestRegressor` hatayı `5.087 dk`'ya çekmiş; ardışık olarak artık hataları düzelten **`GBTRegressor`** ise **RMSE = 4.789 dk** (%20.2 iyileşme), **MAE = 3.162 dk** (%23.9 iyileşme) ve **$R^2 = 0.8053$** ile yolculuk süresi varyansının **%80.5'ini** açıklamıştır.

---

## 3. Hata Analizi (Saatlik ve İlçe Bazlı Davranış)

### 3.1 Günün Saatine Göre Tahmin Hatası
- **En düşük hata (Gece akıcı trafik):** Saat `02:00–04:00` arasında ortalama mutlak hata **2.22–2.34 dk** seviyesindedir (trafik öngörülebilir).
- **En yüksek hata (İş saatleri trafik oynaklığı):** Saat `09:00–13:00` arasında MAE **3.51–3.69 dk**'ya yükselmektedir. Bunun nedeni aynı mesafedeki yolculukların ani trafik tıkanıklıkları nedeniyle farklı süreler almasıdır.
- **Hafif sistematik fark (`actual > pred`):** Test haftasında (25–31 Ocak) ortalama gerçek süre tahminlerden ~0.5–1.0 dk daha yüksektir (Ocak sonu hava/trafik yoğunluğu artışı).

### 3.2 İlçe (`PU_Borough`) Bazlı Performans (`GBTRegressor`)

| İlçe (`PU_Borough`) | Test Yolculuk Sayısı | Ort. Gerçek Süre (dk) | Ort. Tahmin Süre (dk) | MAE (dk) |
|---|---:|---:|---:|---:|
| **Manhattan** | 587,577 | 13.15 | 12.53 | **2.91** |
| **Queens** | 48,138 | 33.41 | 31.56 | **6.15** |
| **Brooklyn** | 1,649 | 17.63 | 16.78 | **4.26** |
| **Bronx** | 133 | 16.05 | 15.61 | **4.32** |
| Staten Island | 3 | 48.96 | 26.72 | 22.52 |
| EWR | 1 | 4.02 | 6.94 | 2.92 |

Manhattan'da ortalama 13.15 dk'lık yolculuklarda hata yalnızca **2.91 dk**'dır. Queens çıkışlı yolculuklar çoğunlukla uzun mesafeli havalimanı (JFK/LGA) yolculukları olduğu için ortalama süre `33.41 dk` olup görece hata oranı (~%18.4) tutarlıdır.

![Spark MLlib Regresyon Sonuçları](figures/02_mllib_regression_results.png)

---

## 4. Çıktılar ve Sonraki Aşamaya Bağlantı

Kazanan `GBTRegressor` modeli (tüm `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, `StandardScaler` ön işleme adımları dahil tek `PipelineModel` olarak) **`models/eta_best_model`** dizinine kaydedilmiştir. Aşama 3'teki Spark Structured Streaming uygulaması bu modeli doğrudan yükleyerek Kafka'dan gelen canlı yolculukları anlık olarak skorlamaktadır.
