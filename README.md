# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Gerçek bir kentsel yol ağı üzerinde çalışan, trafik telemetrisini gerçek zamanlı akış işleme boru hattıyla analiz eden ve kavşak sinyal planlarını makine öğrenmesi kullanmadan eşik (threshold) tabanlı kurallarla uyarlayan servis tabanlı prototip sistem.

---

## 1. Problem Tanımı ve Amaç

Sabit zamanlı trafik sinyal planları, gün içi ani talep artışlarına ve yönsel yoğunluk bozulmalarına doğrudan yanıt veremez. Bu proje, birbirini trafik akışı açısından etkileyen bağlantılı sinyalize kavşaklardan üretilen akış verisinin yakın gerçek zamanlı olarak işlenmesini ve yoğunluk belirli eşikleri aştığında uygun sinyal planının otomatik biçimde devreye alınmasını hedefler.

Temel amaçlar:
- SUMO, Apache Kafka, Apache Spark Structured Streaming, ClickHouse, Grafana ve Docker Compose teknolojilerini modüler ve yeniden üretilebilir tek bir mimaride birleştirmek.
- Analiz katmanı (Spark) ile kontrol karar katmanını (`decision-service`) kesin olarak birbirinden ayırmak.
- Eşik + hysteresis + ardışık pencere + minimum bekleme süresi (cooldown) tabanlı adaptif kontrolü, aynı yol ağı ve aynı trafik talebi altında sabit zamanlı kontrolle deneysel olarak karşılaştırmak.

---

## 2. Seçilen Gerçek Harita Konumu ve Yol Ağı

Simülasyon ağı, **OpenStreetMap (OSM)** verileri üzerinden **Berlin (Unter den Linden, Pariser Platz, Wilhelmstraße, Straße des 17. Juni, Ebertstraße ve Dorotheenstraße çevresi)** bölgesinden alınarak Eclipse SUMO `netconvert 1.29.0` ile dönüştürülmüştür ([sumo/network/network.net.xml](sumo/network/network.net.xml)).

- **Coğrafi Sınır (WGS84 `origBoundary`):** `13.351884, 52.511133` – `13.397916, 52.519734` (UTM Zone 33N)
- **Ağ Alanı (`convBoundary`):** `1102.85 m × 598.93 m`
- **Sinyalize Kavşak Sayısı:** Toplam **7 sinyalize kavşak** (**6 adaptif** + **1 sabit**)
  - **Adaptif kontrol edilen 6 kavşak:** `GS_25661386`, `GS_25662542`, `GS_cluster_1348697004_1447899974`, `GS_cluster_25661285_26870585`, `GS_cluster_26870674_26873454_3463621768_3463621770`, `joinedS_21487180_25662552`
  - **Sabit kontrol edilen 1 kavşak:** `GS_25661287` (yalnızca tek ana yeşil faza sahip olduğu için `fixed_default` olarak bırakılmıştır)

> **Veri Kaynağı Atfı:** Yol geometrisi ve kavşak bağlantıları OpenStreetMap katkıda bulunanlarına (`© OpenStreetMap contributors`) aittir. Trafik talebi `sumo/generate_routes.py` tarafından deterministik ve tekrarlanabilir biçimde sentetik olarak üretilmiştir.

---

## 3. Sistem Mimarisi ve Veri Akışı

Sistem tamamen servis tabanlıdır. Analiz işlemleri Spark Structured Streaming içinde, sinyal planı seçim kararları bağımsız `decision-service` içinde, planların uygulanması ise TraCI üzerinden `simulator` içinde gerçekleştirilir.

```mermaid
flowchart LR
    OSM["OpenStreetMap<br/>Berlin Yol Ağı (.net.xml)"] --> SIM["Simulator Servisi<br/>SUMO 1.29 + Python TraCI"]
    SIM -->|"1 Hz kavşak telemetrisi"| KRAW["Apache Kafka<br/>Topic: traffic.raw"]
    KRAW --> SPARK["Spark Structured Streaming<br/>10 s Tumbling Pencere Analizi"]
    SPARK -->|"Pencere metrikleri"| KMET["Apache Kafka<br/>Topic: traffic.metrics"]
    SPARK -->|"HTTP JSONEachRow"| CH["ClickHouse 24.8<br/>junction_metrics / control_decisions / run_summaries"]
    KMET --> DEC["Decision Service<br/>Eşik + Hysteresis + 2 Pencere + 40 s Cooldown"]
    DEC -->|"Plan değişim kararı"| KDEC["Apache Kafka<br/>Topic: traffic.decisions"]
    KDEC -->|"TraCI setProgram() geri besleme"| SIM
    SIM -->|"Uygulanan karar + E2E gecikme + tripinfo özeti"| CH
    CH -->|"Native Port 9000"| GRAF["Grafana 11.2<br/>Canlı İzleme Paneli"]
```

### Kafka Topic Yapısı
| Topic | Üretici | Tüketici | İçerik |
| --- | --- | --- | --- |
| `traffic.raw` | `simulator` | `spark-processor` | Saniyelik kavşak araç, kuyruk, hız, bekleme, doluluk ve yön (`dir1`/`dir2`) metrikleri |
| `traffic.metrics` | `spark-processor` | `decision-service` | 10 saniyelik tamamlanmış pencere (`sample_count == 10`) özet metrikleri |
| `traffic.decisions` | `decision-service` | `simulator` | Kavşak bazlı hedef sinyal planı, yoğunluk seviyesi ve zaman damgaları |

---

## 4. Kullanılan Teknolojiler ve Kütüphane Sürümleri

| Bileşen / Kütüphane | Sürüm | Kullanım Amacı |
| --- | --- | --- |
| Docker & Docker Compose | Compose v2 | Tüm servislerin konteyner tabanlı orkestrasyonu |
| Python (Base Image) | `python:3.11-slim` | `simulator` ve `decision-service` çalışma ortamı |
| Eclipse SUMO (`eclipse-sumo`) | `1.29.0.1` | Mikroskobik trafik simülasyonu |
| TraCI (`traci`) | `1.29.0` | Simülasyondan canlı veri okuma ve sinyal programı değiştirme |
| `kafka-python` | `3.0.13` | Python Kafka üretici/tüketici istemcisi |
| Apache Kafka | `apache/kafka:3.7.0` | KRaft modunda gerçek zamanlı mesaj akışı (ZooKeeper gerektirmez) |
| Apache Spark | `apache/spark:3.5.3-python3` | Spark Structured Streaming ile pencere tabanlı akış analizi |
| Spark Kafka Connector | `spark-sql-kafka-0-10_2.12:3.5.3` | Spark–Kafka entegrasyon JAR paketi |
| ClickHouse | `clickhouse/clickhouse-server:24.8` | Analitik zaman serisi ve deney özetleri saklama |
| Grafana | `grafana/grafana:11.2.0` | Gerçek zamanlı kavşak izleme panosu |
| Grafana ClickHouse Plugin | `grafana-clickhouse-datasource` | Grafana–ClickHouse bağlantı eklentisi |
| Matplotlib (Docker içinde) | Güncel PyPI sürümü | Deney karşılaştırma grafiklerinin (`results/figures/`) üretimi |

---

## 5. Sinyal Planları, Trafik Senaryoları ve Karar Mantığı

### 5.1 Önceden Tanımlı Sinyal Planları (`sumo/generate_tls_plans.py`)
Adaptif 6 kavşağın her biri için iki ana yeşil fazın (`dir1`, `dir2`) sürelerini ayarlayan 5 plan (`sumo/tls/network_tls_plans.add.xml`) üretilir; ara sarı/kırmızı geçiş fazları orijinal geometriden korunur:

| Plan Kimliği | Ana Faz 1 (`dir1`) Yeşil | Ana Faz 2 (`dir2`) Yeşil | Kullanım Durumu |
| --- | --- | --- | --- |
| `fixed_default` | 30 s | 30 s | Sabit zamanlı referans plan |
| `plan_low` | 22 s | 22 s | Düşük yoğunluk (`low`) |
| `plan_medium` | 36 s | 36 s | Orta yoğunluk (`medium`) |
| `plan_high_dir1` | 52 s | 18 s | Yüksek yoğunluk, 1. yön baskın (`dir1 >= dir2`) |
| `plan_high_dir2` | 18 s | 52 s | Yüksek yoğunluk, 2. yön baskın (`dir2 > dir1`) |

### 5.2 Trafik Senaryoları (`sumo/generate_routes.py`)
Tüm senaryolar **1200 saniye** simülasyon süresi boyunca aynı ağ ve aynı rota kümesi üzerinde çalıştırılır:
- **`normal`:** `[0–1200 s]` tüm giriş gruplarında dengeli `450 araç/saat` akış.
- **`surge_1`:** `[0–300 s]` normal (`450`), `[300–900 s]` en fazla rotaya sahip birincil giriş grubunda ani talep artışı (`1200 araç/saat`, diğer girişler `300 araç/saat`), `[900–1200 s]` normal (`450`).
- **`surge_2`:** `[0–300 s]` normal (`450`), `[300–900 s]` ikincil giriş grubunda (farklı koridor/katılım yönü) ani talep artışı (`1200 araç/saat`, diğer girişler `300 araç/saat`), `[900–1200 s]` normal (`450`).

### 5.3 Karar Servisi Eşik ve Kararlılık Mantığı (`services/decision/decision_service.py`)
Spark, `sim_time` üzerinden deterministik **10 saniyelik tumbling pencereler** üretir (`sample_count == 10` olduğunda yayınlar). Karar servisi her `(run_id, junction_id)` çifti için bağımsız durum tutar ve `.env` üzerinden yapılandırılan şu parametreleri uygular:

| Parametre | Varsayılan Değer | Açıklama |
| --- | --- | --- |
| `DECISION_MED_ENTER_QUEUE` / `WAIT` | `1.5 araç` / `12.0 s` | `low -> medium` giriş eşiği |
| `DECISION_MED_EXIT_QUEUE` / `WAIT` | `0.8 araç` / `6.0 s` | `medium -> low` çıkış (hysteresis) eşiği |
| `DECISION_HIGH_ENTER_QUEUE` / `WAIT` | `4.0 araç` / `35.0 s` | `medium/low -> high` giriş eşiği |
| `DECISION_HIGH_EXIT_QUEUE` / `WAIT` | `2.5 araç` / `20.0 s` | `high -> medium/low` çıkış (hysteresis) eşiği |
| `DECISION_CONSECUTIVE_WINDOWS` | `2` | Plan değişikliği için ardışık pencere sayısı |
| `DECISION_COOLDOWN_SIM_SECONDS` | `40 s` | İki plan değişimi arası minimum simülasyon süresi |

Yüksek yoğunluk (`high`) durumunda `avg_dir1_queue` ile `avg_dir2_queue` (eşitlikte `avg_dir1_waiting_time` ile `avg_dir2_waiting_time`) karşılaştırılarak `plan_high_dir1` veya `plan_high_dir2` seçilir.

---

## 6. Sıfırdan Kurulum ve Çalıştırma

### Ön Koşullar
- Docker Desktop / Docker Engine (Compose v2 destekli)
- Git

### Adım 1: Ortam Dosyasını Hazırlayın
```bash
git clone <repo-url>
cd adaptive-traffic-control
cp .env.example .env
```
*(PowerShell için: `Copy-Item .env.example .env`)*

### Adım 2: Çekirdek Servisleri Başlatın
> **Önemli Başlatma Sırası (Spark Isınması):** `docker compose up --build` tek komutla tüm servisleri ayağa kaldırır ve `kafka-init` tamamlanana kadar bağımlı servisleri bekletir. Ancak Spark Structured Streaming oturumunun JVM ve Kafka bağlantısını başlatması yaklaşık 15–20 saniye sürdüğünden (`SPARK_STARTING_OFFSETS=latest`), ilk pencerelerin kaçırılmaması için önce altyapı + akış servislerini başlatıp ardından simülatörü çalıştırmanız önerilir:

```bash
docker compose up -d --build kafka kafka-init clickhouse grafana spark-processor decision-service
```

Spark hazır olma mesajını (`[INFO] window=10s`) doğrulayın:
```bash
docker logs -f spark-processor
```

### Adım 3: ClickHouse Şemasının Yüklendiğini Doğrulayın (Gerekirse Elle Yükleme)
İlk kurulumda `clickhouse/init.sql` otomatik çalışır. Mevcut bir volume üzerine yeni tabloları uygulamak isterseniz:

**Bash (Linux / macOS / Git Bash):**
```bash
docker exec -i clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" --multiquery' < clickhouse/init.sql
```

**PowerShell (Windows):**
```powershell
Get-Content clickhouse/init.sql -Raw | docker exec -i clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -d "$CLICKHOUSE_DB" --multiquery'
```

### Adım 4: Tekil Simülasyon Çalıştırma
```bash
docker compose run --rm -e SUMO_SCENARIO=surge_1 -e CONTROL_MODE=adaptive -e SUMO_SEED=42 simulator
```
Sabit zamanlı karşılaştırma koşusu için `-e CONTROL_MODE=fixed` parametresini kullanın.

### Adım 5: Grafana Canlı İzleme Paneline Erişim
- URL: `http://localhost:3000`
- Kullanıcı adı / Şifre: `.env` içindeki `GRAFANA_USER` / `GRAFANA_PASSWORD` (varsayılan `admin` / `admin`)
- Dashboard: **Traffic Control → Adaptive Traffic Signal Control — Live Monitor**

---

## 7. Deneyleri ve Analizi Yeniden Üretme

### 18 Koşuluk Otomatik Deney Tarama (3 Senaryo × 2 Mod × 3 Tohum)
```bash
python scripts/run_experiments.py --scenarios normal surge_1 surge_2 --modes fixed adaptive --seeds 42 123 2026 --duration 1200 --sleep 0.1
```

> **Dosya Notu:** `results/latest_manifest.json` ve `results/latest_run_summaries.csv` yalnızca en son çalıştırılan partiye (`surge_2`, 6 koşum) aittir. Tüm **18 koşumun** birleştirilmiş özeti `results/all_18_run_summaries.csv`, kuyruk uzunluğu metrikleri `results/queue_metrics_18_runs.csv` ve karşılaştırma tablosu `results/comparison_summary.csv` dosyalarındadır.

### Karşılaştırma Tablolarını ve PNG Grafikleri Docker İçinde Yeniden Üretme
Host bilgisayara ek Python paketi kurmadan:

**PowerShell:**
```powershell
docker run --rm -v "${PWD}:/app" -w /app python:3.11-slim sh -c "pip install -q --no-cache-dir matplotlib && python scripts/analyze_experiments.py --inputs results/exp_20261225_050716_run_summaries.csv results/exp_20261225_surge2_run_summaries.csv --queue-csv results/queue_metrics_18_runs.csv --out-dir results"
```

**Bash:**
```bash
docker run --rm -v "$(pwd):/app" -w /app python:3.11-slim sh -c "pip install -q --no-cache-dir matplotlib && python scripts/analyze_experiments.py --inputs results/exp_20261225_050716_run_summaries.csv results/exp_20261225_surge2_run_summaries.csv --queue-csv results/queue_metrics_18_runs.csv --out-dir results"
```

---

## 8. Deney Sonuçları Özeti

Tüm senaryolar **3 farklı rastgele tohum (`42, 123, 2026`)** ile sabit ve adaptif modlarda eşit başlangıç koşulları ve aynı rota dosyalarıyla çalıştırılmıştır (toplam **18 koşum**).

### 8.1 Sistem ve Akış Performansı
| Sistem Metriği | Ölçülen Değer |
| --- | --- |
| Toplam Analiz Edilen Koşum | `18 / 18` |
| Veri Akışı Sürekliliği (Spark 10 s Pencere) | `18 / 18` koşumda `720 / 720` eksiksiz satır (`%100`) |
| Toplam Teleport Sayısı | `0` |
| Ortalama Ham Veri İşleme Hızı (`sleep=0.1 s`) | `~39.92 kayıt/sn` |
| Ortalama Pencere Çıktı Hızı | `~3.99 satır/sn` |
| Genel Uçtan Uca (E2E) Karar Gecikmesi | Ortalama **`967.3 ms`**, Maksimum **`1956 ms`** |

### 8.2 Trafik Performansı (Sabit vs Adaptif — 3 Tohum Ortalama ± Std)
| Senaryo | Metrik | Sabit Zamanlı | Adaptif Kontrol | Değişim (%) |
| --- | --- | ---: | ---: | ---: |
| `normal` | Tamamlanan Araç | `381.67 ± 3.79` | `377.33 ± 0.58` | `-1.14%` |
| `normal` | Throughput (araç/saat) | `1145.00 ± 11.36` | `1132.00 ± 1.73` | `-1.14%` |
| `normal` | Ort. Bekleme Süresi (s) | `42.04 ± 1.07` | `45.16 ± 0.81` | `+7.42%` |
| `normal` | Ort. Seyahat Süresi (s) | `145.85 ± 2.03` | `149.23 ± 1.07` | `+2.32%` |
| `normal` | Ort. Zaman Kaybı (s) | `62.11 ± 1.48` | `65.95 ± 0.90` | `+6.19%` |
| `normal` | Ort. Duruş Sayısı | `1.63 ± 0.03` | `1.64 ± 0.06` | `+1.02%` |
| `normal` | Ort. Hız (m/s) | `6.39 ± 0.08` | `6.21 ± 0.06` | `-2.76%` |
| `normal` | Ort. Kuyruk Uzunluğu (araç/kavşak) | `2.70 ± 0.04` | `2.95 ± 0.05` | `+9.26%` |
| `normal` | Tepe Kuyruk Uzunluğu (araç) | `21.00 ± 0.00` | `23.00 ± 0.00` | `+9.52%` |
| `surge_1` | Tamamlanan Araç | `432.67 ± 0.58` | `468.67 ± 2.31` | **`+8.32%`** |
| `surge_1` | Bitmemiş Araç | `89.33 ± 1.53` | `72.33 ± 2.31` | **`-19.03%`** |
| `surge_1` | Throughput (araç/saat) | `1298.00 ± 1.73` | `1406.00 ± 6.93` | **`+8.32%`** |
| `surge_1` | Ort. Bekleme Süresi (s) | `49.44 ± 1.02` | `46.33 ± 1.75` | **`-6.29%`** |
| `surge_1` | Ort. Seyahat Süresi (s) | `154.81 ± 0.62` | `153.38 ± 2.24` | **`-0.93%`** |
| `surge_1` | Ort. Zaman Kaybı (s) | `75.02 ± 0.83` | `73.48 ± 2.44` | **`-2.05%`** |
| `surge_1` | Ort. Duruş Sayısı | `1.82 ± 0.02` | `1.81 ± 0.07` | **`-0.73%`** |
| `surge_1` | Ort. Hız (m/s) | `5.72 ± 0.03` | `5.76 ± 0.08` | **`+0.76%`** |
| `surge_1` | Ort. Kuyruk Uzunluğu (araç/kavşak) | `3.61 ± 0.11` | `3.50 ± 0.10` | **`-3.15%`** |
| `surge_1` | Tepe Kuyruk Uzunluğu (araç) | `27.00 ± 0.00` | `23.67 ± 1.53` | **`-12.35%`** |
| `surge_2` | Tamamlanan Araç | `403.00 ± 1.00` | `392.33 ± 2.52` | `-2.65%` |
| `surge_2` | Throughput (araç/saat) | `1209.00 ± 3.00` | `1177.00 ± 7.55` | `-2.65%` |
| `surge_2` | Ort. Bekleme Süresi (s) | `42.62 ± 0.63` | `45.96 ± 1.24` | `+7.82%` |
| `surge_2` | Ort. Seyahat Süresi (s) | `144.92 ± 1.40` | `147.33 ± 1.83` | `+1.66%` |
| `surge_2` | Ort. Zaman Kaybı (s) | `64.03 ± 1.06` | `67.27 ± 1.63` | `+5.06%` |
| `surge_2` | Ort. Duruş Sayısı | `1.61 ± 0.04` | `1.64 ± 0.06` | `+2.28%` |
| `surge_2` | Ort. Hız (m/s) | `6.32 ± 0.06` | `6.17 ± 0.08` | `-2.32%` |
| `surge_2` | Ort. Kuyruk Uzunluğu (araç/kavşak) | `4.59 ± 0.08` | `5.19 ± 0.09` | `+13.06%` |
| `surge_2` | Tepe Kuyruk Uzunluğu (araç) | `26.67 ± 0.58` | `31.00 ± 0.00` | `+16.25%` |

> **Metrik Notu:** `Ort. Kuyruk Uzunluğu` ve `Tepe Kuyruk Uzunluğu` değerleri ClickHouse `junction_metrics` tablosundaki 10 saniyelik kavşak pencerelerinden hesaplanmıştır. `junction_metrics.avg_waiting_time` alanı kavşaktaki tüm giriş şeritlerinin toplam beklemesini ölçtüğünden, araç başı ortalama bekleme süresinde SUMO `tripinfo` kaynaklı `avg_waiting_time_s` metriği esas alınmıştır. Grafana/ClickHouse'taki hız (`junction_metrics.avg_speed`, ör. `surge_1` s42 için `10.49 m/s`) anlık kavşak giriş hızını; `tripinfo` tablosundaki hız (`avg_speed_ms`, ör. `5.76 m/s`) dur-kalk ve beklemeler dahil tüm rota ortalamasını gösterir.

### 8.3 Senaryo Bazlı Kontrol Kararlılığı ve Gecikme
| Senaryo | Ort. Plan Değişimi | Ort. E2E Gecikme (ms) | Maks. E2E Gecikme (ms) |
| --- | ---: | ---: | ---: |
| `normal` | `92.3` | `922.3` | `1549` |
| `surge_1` | `85.7` | `882.8` | `1434` |
| `surge_2` | `72.0` | `1096.7` | `1956` |

### 8.4 Karşılaştırma Grafikleri

| Performans Karşılaştırması | Performans Karşılaştırması |
| :---: | :---: |
| ![Ortalama Bekleme Süresi](results/figures/waiting_time_comparison.png) | ![Ortalama Kuyruk Uzunluğu](results/figures/queue_length_comparison.png) |
| ![Throughput Karşılaştırması](results/figures/throughput_comparison.png) | ![Ortalama Seyahat Süresi](results/figures/travel_time_comparison.png) |
| ![Ortalama Zaman Kaybı](results/figures/time_loss_comparison.png) | ![Ortalama Duruş Sayısı](results/figures/stops_comparison.png) |
| ![Ortalama Hız](results/figures/speed_comparison.png) | ![Uçtan Uca Karar Gecikmesi](results/figures/e2e_latency_by_scenario.png) |

### 8.5 Canlı İzleme Paneli (Grafana)

Aşağıdaki görseller, `surge_1` senaryosunun adaptif kontrol koşumu (`surge_1_adaptive_s42_exp_20261225_050716`, 6 adaptif kavşak, 89 plan değişimi, ortalama `862 ms` E2E gecikme) için ClickHouse verisi üzerinden gerçek zamanlı olarak beslenen Grafana panosunu göstermektedir:

![Grafana Canlı İzleme Paneli — Üst Görünüm (KPI, Kuyruk, Bekleme ve Aktif Sinyal Planı)](results/figures/grafana_dashboard.png)
![Grafana Canlı İzleme Paneli — Alt Görünüm (Hız, E2E Gecikme ve Kontrol Kararları Zaman Çizelgesi)](results/figures/grafana_dashboard_decisions.png)

---

## 9. Kısa Bilimsel Tartışma

Deney sonuçları, büyük veri tabanlı gerçek zamanlı geri besleme döngüsünün düşük gecikmeyle (`~0.97 s` ortalama E2E gecikme, `%100` pencere sürekliliği, `0` teleport) kararlı biçimde çalıştığını kanıtlamaktadır. Trafik performansı açısından iki önemli gözlem ortaya çıkmıştır:

1. **Ana Koridor Talebinde Belirgin Kazanım (`surge_1`):** En yoğun ana koridor girişinde talep artışı yaşandığında, adaptif sistem baskın yöne `52 s / 18 s` yeşil dağılımı vererek darboğazı açmış; throughput’u **`+8.32%`** artırmış, bitmemiş araç sayısını **`-19.03%`**, araç başı bekleme süresini **`-6.29%`**, ortalama kuyruk uzunluğunu **`-3.15%`** ve tepe kuyruk uzunluğunu **`-12.35%`** azaltmıştır.
2. **Normal ve Yan Koridor Senaryolarında Performans Düşüşü (`normal` ve `surge_2`):**
   - **Sık Plan Değişimi ve Faz Sıfırlama Etkisi:** `normal` senaryoda ortalama `92.3`, `surge_2` senaryosunda `72.0` kez `traci.trafficlight.setProgram()` çağrılmıştır. SUMO’da program değişimi mevcut faz sayacını başa aldığı için, düşük yoğunlukta sık geçişler ek sarı/kırmızı geçiş kayıplarına yol açmaktadır.
   - **Koordinasyonsuz Yerel Karar:** Her kavşak kendi yerel kuyruğuna göre bağımsız karar vermektedir. `surge_2` senaryosunda bir kavşakta uzatılan yeşil faz, akış yönündeki komşu kavşakta (`offset` koordinasyonu olmadan) kuyruk birikmesini tetikleyerek ortalama kuyruk uzunluğunu (`+13.06%`) ve bekleme süresini (`+7.82%`) artırmıştır.
   - **Eşik Kalibrasyonu:** `DECISION_MED_ENTER_QUEUE=1.5` eşiği `normal` trafikte dahi kavşakları sürekli `plan_low` ve `plan_medium` arasında salınıma sokmuştur. Gelecek çalışmada faz bitiminde (phase-aligned) plan geçişi, komşu kavşaklar arası yeşil dalga (offset) koordinasyonu ve senaryo bazlı daha geniş ölü bant (hysteresis) ayarları ile `normal` ve `surge_2` performansı da iyileştirilebilir.

Detaylı akademik rapor için bkz. [docs/final_report.md](docs/final_report.md).
