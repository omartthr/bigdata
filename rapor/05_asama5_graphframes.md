# Rapor 05 – Aşama 5: GraphFrames ile NYC Taksi Mobilite Ağı Analizi

> **Notebook:** [notebooks/05_graphframes.ipynb](../notebooks/05_graphframes.ipynb)  
> **Kullanılan Bileşenler:** **GraphFrames `0.12.3`** (`GraphFrame`, `inDegrees`, `outDegrees`, `degrees`, `pageRank`, `connectedComponents`, `stronglyConnectedComponents`, `find` Motif Finding) — *Scala tabanlı GraphX yerine yönerge gereği PySpark uyumlu GraphFrames kullanılmıştır*  
> **Toplam Çalışma Süresi:** `69.3 sn`

---

## 1. Graf Yapısının Tanımlanması

- **Düğümler (Vertices):** `zones_clean.parquet` içindeki **`263`** geçerli NYC taksi bölgesi (`id = LocationID`, `Borough`, `Zone`, `service_zone`).
- **Kenarlar (Edges):** Bölgeler arası yönlü yolculuk akışları (`src = PULocationID`, `dst = DOLocationID`, `src != dst`; özellikler: `trip_count`, `avg_fare`, `avg_duration_min`, `total_revenue`).
  - Bölge içi (`src == dst`, self-loop) yolculuklar **`109,777`** (**%4.13**) olarak ayrıca raporlanmıştır.
  - **Tam Graf (`g`):** `263` düğüm, **`14,951` yönlü kenar** (ağ yoğunluğu: `0.2170`).
  - **Ana Koridor Alt Grafı (`g_major`, `trip_count >= 100`):** `263` düğüm, **`2,757` güçlü yönlü kenar**.

---

## 2. Uygulanan GraphFrames Algoritmaları ve Sonuçları

### 2.1 Degree Analysis (Derece Analizi)

| Sıra | Bölge (`Zone`) | İlçe | `inDegree` | `outDegree` | Toplam `degree` |
|---:|---|---|---:|---:|---:|
| 1 | **JFK Airport** | Queens | 155 | **255** | **410** |
| 2 | **LaGuardia Airport** | Queens | 116 | **253** | **369** |
| 3 | Times Sq/Theatre District | Manhattan | 114 | 219 | 333 |
| 4 | Penn Station/Madison Sq West | Manhattan | 103 | 228 | 331 |
| 5 | Midtown Center | Manhattan | 106 | 215 | 321 |

**Yorum:** **JFK (`outDegree = 255/262`)** ve **LaGuardia (`outDegree = 253/262`)** havalimanları neredeyse tüm NYC bölgelerine doğrudan yolcu dağıtan (%97 kapsam) dev süper-dağıtıcı merkezlerdir. Ana koridor alt grafında (`>=100` yolculuk) da JFK (`degree=230`) ve LGA (`161`) açık ara liderdir.

### 2.2 PageRank Analizi (`resetProbability=0.15`, `maxIter=15`)

| Sıra | Bölge (`Zone`) | İlçe | PageRank Skoru |
|---:|---|---|---:|
| 1 | **East Village** | Manhattan | **5.1375** |
| 2 | **Morningside Heights** | Manhattan | **4.3815** |
| 3 | **JFK Airport** | Queens | **4.0825** |
| 4 | East Harlem North | Manhattan | 3.6225 |
| 5 | Central Harlem | Manhattan | 3.4124 |
| 6 | Upper West Side North | Manhattan | 3.4016 |
| 7 | Upper East Side North | Manhattan | 3.1623 |
| 8 | Lenox Hill West | Manhattan | 3.0175 |
| 9 | Times Sq/Theatre District | Manhattan | 2.9517 |
| 10 | Murray Hill | Manhattan | 2.9060 |

**İlçe Bazlı PageRank Özeti:**
- **Manhattan** (69 bölge): Toplam PageRank **151.923** (Ortalama **2.202**) → Ağ merkeziliğinin **%57.8'i**.
- **Queens** (69 bölge): Toplam **43.077** (Ortalama `0.624`).
- **Brooklyn** (61 bölge): Toplam **35.312** (Ortalama `0.579`).
- **Bronx** (43 bölge): Toplam **21.628** (Ortalama `0.503`).
- **Staten Island** (20 bölge): Toplam **9.938** (Ortalama `0.497`).

### 2.3 Connected Components & Strongly Connected Components
- **Tam Graf Bağlı Bileşenleri (Connected Components):**
  - `263` bölgeden **`260`'ı tek bir dev bağlı bileşen** içinde yer almaktadır.
  - Yalnızca **3 bölge** tamamen izoledir (`LocationID = 103, 104` — araç trafiğine kapalı Governor's/Ellis/Liberty adaları ve `LocationID = 110` — Staten Island Great Kills Park). Bu bulgu graf algoritmasının gerçek coğrafi kısıtları otomatik olarak yakaladığını gösterir!
- **Ana Koridor Alt Grafı (`>=100` yolculuk) Güçlü Bağlı Bileşenleri (SCC):**
  - Karşılıklı yoğun erişime sahip ana çekirdek ağ yalnızca **`64` bölgeden** oluşmaktadır (**58 Manhattan + 6 Queens**); kalan **`199` bölge** yüksek hacimli karşılıklı döngü dışında (çeper/uç bölge) kalmaktadır.

### 2.4 Motif Finding (`find()`)
1. **Karşılıklı Gidiş–Dönüş Çiftleri (`(a)-[e1]->(b); (b)-[e2]->(a)`):**
   - Ana koridor grafında toplam **`1,015`** karşılıklı çift bulunmuştur.
   - En yoğun çiftler:
     - **Upper East Side North ↔ Upper East Side South:** `39,508` iki yönlü yolculuk (`18,512` / `20,996`, asimetri `0.88`)
     - **Midtown Center ↔ Upper East Side South:** `18,348` (`9,883` / `8,465`, asimetri `1.17`)
     - **Lincoln Square East ↔ Upper West Side South:** `16,711` (`8,536` / `8,175`, asimetri `1.04`)
     - **Penn Station ↔ Times Sq/Theatre District:** `12,389` (`6,765` / `5,624`, asimetri `1.20`)
2. **Ağır 3'lü Aktarma Zincirleri (`(a)-[e1]->(b); (b)-[e2]->(c)`, kenar ≥ 5.000 yolculuk):**
   - Toplam **`165`** ağır zincir tespit edilmiştir.
   - En yoğun zincir: **`Midtown Center → Upper East Side South → Upper East Side North`** (`9,883 + 20,996 = 30,879` yolculuk).

![GraphFrames PageRank ve Mobilite Ağı](figures/05_graphframes_network.png)
