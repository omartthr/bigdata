# Rapor 04 – Aşama 4: Spark SQL ile Veri Sorgulama ve Analizi

> **Notebook:** [notebooks/04_spark_sql.ipynb](../notebooks/04_spark_sql.ipynb)  
> **Kullanılan Bileşenler:** Spark SQL (`createOrReplaceTempView`, `SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, çift `INNER JOIN`, `WITH` CTE, `CASE WHEN`, `COUNT/AVG/SUM/MAX/MIN`, `PERCENTILE_APPROX`, Window Functions: `ROW_NUMBER() OVER`, `SUM() OVER`)  
> **Toplam Çalışma Süresi:** `43.4 sn`

---

## 1. Temporary View Yapısı

Temizlenmiş `trips_clean.parquet` (**2,658,260 satır**) ve `zones_clean.parquet` (**263 satır**) Spark DataFrame'leri sırasıyla **`trips`** ve **`zones`** geçici görünümleri (Temporary View) olarak kaydedilmiş ve tüm analizler saf **Spark SQL** üzerinden çalıştırılmıştır.

---

## 2. Altı Analitik Spark SQL Sorgusu ve Bulgular

### Sorgu 1: Saatlik Talep, Trafik Hızı ve Ciro (`GROUP BY`, `ORDER BY`, `COUNT/AVG/SUM`)
- **En yoğun saat:** `18:00` (**193,136 yolculuk**, **\$5.14M** ciro); en yüksek ciro saati `17:00` (**\$5.23M**, `187,844` yolculuk).
- **En düşük talep:** `04:00` (`12,111` yolculuk, **\$0.38M**).
- **Trafik hız düşüşü:** Ortalama hız sabah `05:00`'te **19.92 mph** iken akşam zirvesinde (`17:00`) **9.83 mph**'e (%50.7 düşüş!) gerilemektedir.

### Sorgu 2: En Yüksek Cirolu İlk 15 Taksi Koridoru (Çift `INNER JOIN` + `HAVING`)
`trips` tablosu `zones` ile hem biniş (`z_pu`) hem iniş (`z_do`) üzerinden birleştirilmiştir (`PULocationID <> DOLocationID`, `HAVING COUNT(*) >= 500`):

| Sıra | Biniş Bölgesi | İniş Bölgesi | Yolculuk | Ort. Mesafe | Ort. Süre | Ort. Ücret | Toplam Ciro (USD) |
|---:|---|---|---:|---:|---:|---:|---:|
| 1 | JFK Airport (Queens) | Times Sq/Theatre District | 5,674 | 18.06 mil | 50.12 dk | \$94.13 | **\$534,118.81** |
| 2 | LaGuardia Airport (Queens) | Times Sq/Theatre District | 5,326 | 10.36 mil | 34.47 dk | \$75.91 | **\$404,320.60** |
| 3 | Upper East Side South | Upper East Side North | 20,996 | 1.06 mil | 7.38 dk | \$15.74 | **\$330,377.45** |
| 4 | Upper East Side North | Upper East Side South | 18,512 | 1.05 mil | 8.02 dk | \$16.08 | **\$297,674.22** |
| 5 | JFK Airport (Queens) | Clinton East | 3,143 | 18.29 mil | 50.31 dk | \$93.48 | **\$293,821.86** |

**Yorum:** En yüksek cirolu ilk 15 koridorun **13'ü havalimanı bağlantılıdır**; şehir içi kısa mesafe hacim lideri ise **Upper East Side South ↔ North** çiftidir (`39,508` iki yönlü yolculuk, ort. `1.06 mil`).

### Sorgu 3: Ödeme Tipine Göre Ücret ve Bahşiş Davranışı (`AVG/MIN/MAX/SUM`, Window Payı)

| Ödeme Tipi | Yolculuk Sayısı | Pay (%) | Ort. Tarife | Ort. Bahşiş | Ort. Bahşiş (%) | Toplam Ciro |
|---|---:|---:|---:|---:|---:|---:|
| **Credit Card** | 2,220,587 | **83.54%** | \$17.87 | **\$4.16** | **%25.80** | **\$61.29M** |
| **Cash** | 408,170 | 15.35% | \$18.14 | \$0.00 | %0.00 | \$9.54M |
| Dispute | 20,785 | 0.78% | \$19.13 | \$0.00 | %0.03 | \$0.51M |
| No Charge | 8,718 | 0.33% | \$17.13 | \$0.01 | %0.04 | \$0.19M |

**Yorum:** Yolculukların %83.5'i kredi kartıyla ödenmekte ve ortalama %25.80 bahşiş bırakılmaktadır. Nakit ödemelerde bahşişin `0.00` görünmesi, NYC TLC taksimetrelerinin yalnızca kartla ödenen bahşişleri dijital olarak kaydetmesinden kaynaklanan önemli bir alan özelliğidir.

### Sorgu 4: Havalimanı vs Şehir İçi Ekonomik Etki (`CTE` + `CASE WHEN`)

| Segment | Yolculuk | Yolculuk Payı (%) | Ciro (Milyon \$) | Ciro Payı (%) | Ort. Mesafe | Ort. Süre | Ort. Hız | Ort. Ücret |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Şehir İçi (Non-Airport)** | 2,393,864 | 90.05% | \$51.46M | 71.93% | 2.05 mil | 12.39 dk | 9.91 mph | \$21.50 |
| **JFK Havalimanı** | 150,726 | 5.67% | \$12.19M | **17.04%** | 16.01 mil | 38.83 dk | 26.62 mph | \$80.89 |
| **LaGuardia (LGA)** | 107,742 | 4.05% | \$7.14M | **9.98%** | 9.70 mil | 27.29 dk | 23.06 mph | \$66.23 |
| **Newark (EWR)** | 5,928 | 0.22% | \$0.75M | 1.05% | 17.94 mil | 36.28 dk | 31.05 mph | \$126.15 |

**Yorum:** Üç havalimanı toplam yolculukların yalnızca **%9.94'ünü** oluştururken **toplam cironun %28.07'sini (\$20.08M)** üretmektedir (şehir içine kıyasla **~3 katı gelir verimliliği**). Ayrıca havalimanı yolculuklarında otoyol kullanımı nedeniyle ortalama hız (`23–31 mph`) şehir içinin (`9.91 mph`) 2.5–3 katıdır.

### Sorgu 5: Her İlçe İçindeki En Yoğun İlk 3 Bölge (`ROW_NUMBER() OVER (PARTITION BY ilce)`)
- **Queens:** Talep neredeyse tamamen iki havalimanında toplanmıştır — **JFK Airport (%54.97)** + **LaGuardia Airport (%36.01)** = ilçe toplamının **%90.98'i**!
- **Manhattan:** Talep çok sayıda mahalleye dengeli dağılmıştır — İlk 3 bölge (**Upper East Side South %5.57**, **Midtown Center %5.55**, **Upper East Side North %5.26**) ilçe toplamının yalnızca %16.38'ini oluşturur.
- **Brooklyn:** En yoğun merkez **Downtown Brooklyn/MetroTech (%13.47)**, ardından **Brooklyn Heights (%9.55)** ve **Fort Greene (%8.93)**.
- **Bronx:** İlk 3 bölge **Mott Haven/Port Morris (%20.29)**, **West Concourse (%11.82)**, **Melrose South (%8.47)**.

### Sorgu 6: Hafta İçi vs Hafta Sonu Trafik Hızı (`CASE WHEN` + `PERCENTILE_APPROX`)

| Gün Tipi | Gün Dilimi | Yolculuk | Ort. Hız (mph) | Ort. Süre (dk) | Medyan Süre (dk) | Ort. Tutar |
|---|---|---:|---:|---:|---:|---:|
| **Hafta İçi** | Öğle (11–15) | 576,282 | **9.74** | **15.99** | 12.57 | \$26.62 |
| **Hafta İçi** | Akşam Zirve (16–20) | 665,002 | 10.77 | 14.66 | 11.60 | \$28.01 |
| **Hafta İçi** | Sabah Zirve (06–10) | 372,151 | 10.82 | 14.88 | 11.45 | \$25.65 |
| **Hafta İçi** | Gece (21–05) | 366,840 | 14.46 | 13.68 | 11.20 | \$28.75 |
| **Hafta Sonu** | Akşam Zirve (16–20) | 205,942 | 10.97 | 14.92 | 11.85 | \$26.43 |
| **Hafta Sonu** | Öğle (11–15) | 204,212 | 11.28 | 13.52 | 10.80 | \$24.83 |
| **Hafta Sonu** | Gece (21–05) | 193,391 | 13.37 | 12.89 | 10.75 | \$26.20 |
| **Hafta Sonu** | Sabah Zirve (06–10) | 74,440 | **15.40** | **11.19** | **8.73** | \$25.45 |

**Yorum:** Şehir içi en yavaş trafik **Hafta İçi Öğle (9.74 mph)** saatlerinde yaşanırken (ticari teslimat + iş trafiği birleşimi), **Hafta Sonu Sabah** saatlerinde hız **15.40 mph**'e (%58 daha hızlı) çıkmakta ve medyan süre `8.73 dk`'ya inmektedir.

![Spark SQL Analiz Grafikleri](figures/04_spark_sql_insights.png)
