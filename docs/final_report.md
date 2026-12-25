# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi — Final Proje Raporu

> **Not:** Bu dosya GitHub deposunda kişisel bilgi (isim, soyisim, öğrenci numarası) içermeyecek şekilde hazırlanmıştır. PDF çıktısı alınırken ders/ekip kapak bilgileri ayrıca eklenecektir.

---

## Özet

Bu çalışmada, gerçek kentsel yol geometrisi üzerinde çalışan, trafik akış verilerini gerçek zamanlı olarak toplayıp pencere tabanlı işleyen ve makine öğrenmesi kullanmaksızın ölçülebilir eşik kurallarıyla kavşak sinyal planlarını uyarlayan servis tabanlı bir prototip sistem geliştirilmiştir. Sistem; Eclipse SUMO, TraCI, Apache Kafka (KRaft), Apache Spark Structured Streaming, ClickHouse, Grafana ve Docker Compose teknolojilerini tek bir modüler mimaride bütünleştirmektedir. Berlin şehir merkezinden OpenStreetMap (OSM) aracılığıyla alınan 7 sinyalize kavşaklı (6 adaptif, 1 sabit) gerçek yol ağı üzerinde normal akış ve iki farklı yoğunluk bozulma senaryosu (`normal`, `surge_1`, `surge_2`) oluşturulmuş; sabit zamanlı kontrol ile eşik tabanlı adaptif kontrol, 3 farklı rastgele tohumla toplam 18 deney koşumunda karşılaştırılmıştır. Elde edilen bulgular, akış altyapısının 18/18 koşumda %100 pencere sürekliliği, sıfır teleport ve ortalama `967.3 ms` uçtan uca karar gecikmesiyle çalıştığını; ana koridor talep artışında (`surge_1`) throughput değerinde `%+8.32`, bitmemiş araç sayısında `%-19.03`, bekleme süresinde `%-6.29` ve tepe kuyruk uzunluğunda `%-12.35` iyileşme sağladığını göstermektedir. Buna karşın `normal` ve `surge_2` senaryolarında yerel kararların koordinasyonsuzluğu ve faz sıfırlama etkisi nedeniyle sınırlı performans kaybı gözlenmiş ve nedenleri tartışma bölümünde ayrıntılı olarak incelenmiştir.

---

## 1. Problem Tanımı ve Motivasyon

Kentsel ulaşım ağlarında yaygın olarak kullanılan sabit zamanlı trafik sinyal planları, tarihsel ortalama taleplere göre önceden hesaplandığından kısa süreli talep patlamalarına, yan yollardan gelen ani katılımlara veya bölgesel kuyruk birikmelerine uyum sağlayamamaktadır. Bu uyumsuzluk kavşaklarda bekleme sürelerinin uzamasına, kuyruk taşmalarına, dur-kalk sayısının artmasına ve koridor kapasitesinin düşmesine neden olmaktadır.

Bu projenin temel problemi, trafik akışı açısından birbirini etkileyen bağlantılı kavşaklardan saniyelik olarak üretilen telemetri akışının yakın gerçek zamanlı biçimde analiz edilmesi, kavşak yoğunluk seviyelerinin ölçülebilir trafik göstergelerine göre sınıflandırılması ve yoğunluk belirli eşikleri ardışık zaman pencerelerinde aştığında önceden tanımlı uygun sinyal planının simülasyon ortamına otomatik olarak geri beslenmesidir.

Çalışmanın hedefleri şunlardır:
1. Makine öğrenmesi veya pekiştirmeli öğrenme kullanmadan, tamamen deterministik, açıklanabilir ve eşik tabanlı bir adaptif sinyal kontrol mekanizması kurmak.
2. Analiz katmanı (Apache Spark) ile kontrol karar katmanını (`decision-service`) mimari olarak ayrıştırmak.
3. Tüm bileşenleri Docker Compose ile başka bir bilgisayarda yeniden üretilebilir kılmak.
4. Sabit zamanlı ve adaptif yaklaşımları aynı yol ağı, rota dosyaları, simülasyon süresi ve rastgele tohumlar altında deneysel olarak kıyaslamak ve hem trafik hem sistem (gecikme, throughput, süreklilik) metriklerini raporlamak.

---

## 2. Seçilen Gerçek Konum ve Veri / Senaryo Hazırlama Süreci

### 2.1 Seçilen Gerçek Yol Ağı (OpenStreetMap → SUMO)
Yol geometrisi ve kavşak bağlantıları **OpenStreetMap (`© OpenStreetMap contributors`)** üzerinden alınarak Eclipse SUMO `netconvert 1.29.0` aracıyla yolcu araçları (`passenger`) sınıfına filtrelenmiş ve UTM Zone 33N projeksiyonuna dönüştürülmüştür (`sumo/network/network.net.xml`).

- **Konum:** Berlin merkez koridoru (*Unter den Linden*, *Pariser Platz*, *Straße des 17. Juni*, *Wilhelmstraße*, *Ebertstraße*, *Dorotheenstraße*, *Behrenstraße*, *Mauerstraße*)
- **Coğrafi Sınır (`origBoundary`, WGS84):** Boylam `13.351884°E – 13.397916°E`, Enlem `52.511133°N – 52.519734°N`
- **Dönüştürülmüş Ağ Boyutu (`convBoundary`):** `1102.85 m × 598.93 m`
- **Kavşak Envanteri:** Ağda trafik akışı açısından birbirini doğrudan etkileyen toplam **7 sinyalize kavşak** bulunmaktadır. `sumo/generate_tls_plans.py` betiği faz yapılarını otomatik sınıflandırmakta; iki ana yeşil faza (süre ≥ 15 s) sahip **6 kavşağı adaptif**, tek ana yeşil faza sahip **1 kavşağı sabit (`fixed_default`)** olarak yapılandırmaktadır:
  - **Adaptif Kavşaklar (6):** `GS_25661386`, `GS_25662542`, `GS_cluster_1348697004_1447899974`, `GS_cluster_25661285_26870585`, `GS_cluster_26870674_26873454_3463621768_3463621770`, `joinedS_21487180_25662552`
  - **Sabit Kavşak (1):** `GS_25661287`

### 2.2 Sinyal Planlarının Oluşturulması
`sumo/generate_tls_plans.py` betiği her kavşağın orijinal sarı ve tüm-kırmızı güvenlik geçiş fazlarını koruyarak iki ana yeşil faz (`dir1`, `dir2`) için 5 statik sinyal programı üretmektedir (`sumo/tls/network_tls_plans.add.xml`):

| Program Adı | `dir1` Yeşil Süresi | `dir2` Yeşil Süresi | Amaç |
| --- | ---: | ---: | --- |
| `fixed_default` | 30 s | 30 s | Sabit zamanlı karşılaştırma tabanı |
| `plan_low` | 22 s | 22 s | Düşük yoğunlukta kısa çevrim |
| `plan_medium` | 36 s | 36 s | Orta yoğunlukta dengeli geniş çevrim |
| `plan_high_dir1` | 52 s | 18 s | Yüksek yoğunlukta 1. yöne öncelik |
| `plan_high_dir2` | 18 s | 52 s | Yüksek yoğunlukta 2. yöne öncelik |

### 2.3 Sentetik Trafik Senaryoları
`sumo/generate_routes.py` betiği ağ sınırlarındaki geçerli giriş ve çıkış kenarlarını tespit edip en az bir sinyalize kavşaktan geçen en kısa yolları (BFS) hesaplayarak giriş gruplarına ayırır. Tüm araçlar standart `passenger` tipindedir (`accel=2.6`, `decel=4.5`, `length=4.5 m`, `maxSpeed=13.9 m/s`, `sigma=0.5`). Üç senaryo `1200 s` süre için üretilmiştir:

1. **`normal` (`network_normal.rou.xml`):** Tüm simülasyon boyunca (`0–1200 s`) her giriş grubundan `450 araç/saat` dengeli talep.
2. **`surge_1` (`network_surge_1.rou.xml`):** `0–300 s` arası normal (`450 araç/saat`), `300–900 s` arası en yüksek rota sayısına sahip birincil giriş grubunda ani talep artışı (`1200 araç/saat`, diğer girişler `300 araç/saat`), `900–1200 s` arası yeniden normal (`450 araç/saat`).
3. **`surge_2` (`network_surge_2.rou.xml`):** `0–300 s` arası normal (`450 araç/saat`), `300–900 s` arası ikincil giriş grubunda farklı koridor yönünden yoğun talep patlaması (`1200 araç/saat`, diğer girişler `300 araç/saat`), `900–1200 s` arası normal (`450 araç/saat`).

---

## 3. Yazılım Mimarisi ve Kullanılan Teknolojiler

### 3.1 Servis Tabanlı Mimari ve Veri Akış Diyagramı
Sistem 7 Docker konteynerinden oluşur (`kafka`, `kafka-init`, `clickhouse`, `grafana`, `simulator`, `spark-processor`, `decision-service`). Yapılandırma parametrelerinin tamamı ortam değişkenleriyle (`.env`) dışsallaştırılmış; analiz (`spark-processor`) ve kontrol karar (`decision-service`) katmanları kesin biçimde ayrılmıştır.

```mermaid
flowchart TD
    subgraph SimLayer["Simülasyon ve Geri Besleme Katmanı"]
        OSM["OpenStreetMap -> SUMO Ağı<br/>7 Sinyalize Kavşak (6 Adaptif)"]
        SIM["simulator<br/>SUMO 1.29 + TraCI + Kafka Producer/Consumer"]
        OSM --> SIM
    end

    subgraph StreamLayer["Veri Akışı ve Analiz Katmanı"]
        KRAW["Kafka Topic: traffic.raw<br/>3 Partition"]
        SPARK["spark-processor<br/>Spark Structured Streaming (10 s Tumbling)"]
        KMET["Kafka Topic: traffic.metrics<br/>3 Partition"]
        SIM -->|"1 Hz kavşak telemetrisi"| KRAW
        KRAW --> SPARK
        SPARK -->|"Tamamlanan pencere (sample_count=10)"| KMET
    end

    subgraph ControlLayer["Karar Katmanı (Spark'tan Ayrı)"]
        DEC["decision-service<br/>Eşik + Hysteresis + 2 Pencere + 40 s Cooldown"]
        KDEC["Kafka Topic: traffic.decisions<br/>3 Partition"]
        KMET --> DEC
        DEC --> KDEC
        KDEC -->|"TraCI setProgram() + E2E latency"| SIM
    end

    subgraph StorageViz["Depolama ve Görselleştirme Katmanı"]
        CH["ClickHouse 24.8<br/>junction_metrics / control_decisions / run_summaries"]
        GRAF["Grafana 11.2<br/>Adaptive Traffic Signal Control — Live Monitor"]
        SPARK -->|"HTTP JSONEachRow"| CH
        SIM -->|"Karar kaydı + tripinfo özeti"| CH
        CH -->|"Native Port 9000"| GRAF
    end
```

### 3.2 Üçüncü Taraf Kütüphaneler ve Araç Sürümleri

| Kategori | Teknoloji / Paket | Sürüm | Görev |
| --- | --- | --- | --- |
| Simülasyon | `eclipse-sumo` | `1.29.0.1` | Mikroskobik trafik simülasyonu |
| Kontrol Arayüzü | `traci` | `1.29.0` | Şerit telemetrisi okuma ve sinyal programı değiştirme |
| Mesaj Kuyruğu | `apache/kafka` | `3.7.0` (KRaft) | Ham telemetri, pencere metriği ve karar akışı |
| Kafka İstemcisi | `kafka-python` | `3.0.13` | Python üretici ve tüketici servisleri |
| Akış İşleme | `apache/spark` | `3.5.3-python3` | Spark Structured Streaming pencere toplulaştırma |
| Spark Bağlayıcı | `spark-sql-kafka-0-10_2.12` | `3.5.3` | Spark’ın Kafka topic’lerinden okuma/yazması |
| Zaman Serisi DB | `clickhouse/clickhouse-server` | `24.8` | Analitik metrik, karar ve koşu özeti saklama |
| Görselleştirme | `grafana/grafana` | `11.2.0` | Canlı izleme panosu (`grafana-clickhouse-datasource`) |
| Çalışma Ortamı | `python:3.11-slim` | `3.11` | `simulator`, `decision-service` ve analiz betikleri |
| Grafik Üretimi | `matplotlib` | Konteyner içi | Deney karşılaştırma grafiklerinin oluşturulması |
| Orkestrasyon | Docker Compose | v2 | Tek dosya ile servis başlatma ve ağ yönetimi |

---

## 4. Eşik (Threshold) ve Karar Mantığı

### 4.1 Spark Pencere Analizi
`services/spark/spark_processor.py`, `traffic.raw` akışından gelen olayları simülasyon zamanına (`sim_time`) göre **10 saniyelik deterministik tumbling pencerelere** böler (`[0,10], [10,20], ..., [1190,1200]`). Her `(run_id, junction_id, pencere)` grubu için ortalama/maksimum kuyruk uzunluğu, ortalama hız, ortalama bekleme süresi, ortalama doluluk ve yön bazlı (`dir1`/`dir2`) kuyruk ile bekleme değerleri hesaplanır. Yalnızca 10 saniyelik örneğin tamamı ulaştığında (`sample_count == 10`) pencere çıktısı hem `traffic.metrics` topic’ine hem ClickHouse `junction_metrics` tablosuna yazılır.

### 4.2 Yoğunluk Sınıflandırma, Hysteresis ve Kararlılık Kuralları
`services/decision/decision_service.py` her `(run_id, junction_id)` için izole durum tutarak ardışık deneyler arasında durum sızıntısını önler:

1. **Hysteresis’li Yoğunluk Sınıflandırması:**
   - `low → medium`: `avg_queue_length >= 1.5` **veya** `avg_waiting_time >= 12.0 s`
   - `medium → low`: `avg_queue_length < 0.8` **ve** `avg_waiting_time < 6.0 s`
   - `low/medium → high`: `avg_queue_length >= 4.0` **veya** `avg_waiting_time >= 35.0 s`
   - `high → medium/low`: `avg_queue_length < 2.5` **ve** `avg_waiting_time < 20.0 s`
2. **Yönsel Plan Seçimi:** `low` için `plan_low`, `medium` için `plan_medium`, `high` için ise `avg_dir1_queue > avg_dir2_queue` (eşitlikte `avg_dir1_waiting_time >= avg_dir2_waiting_time`) koşuluna göre `plan_high_dir1` veya `plan_high_dir2` seçilir.
3. **Ardışık Pencere Doğrulaması:** Hedef plan mevcut plandan farklıysa, kararın yayınlanması için aynı hedef planın **2 ardışık pencerede (`20 s`)** seçilmesi gerekir (`DECISION_CONSECUTIVE_WINDOWS=2`).
4. **Minimum Kontrol Aralığı (Cooldown):** Kararsız salınımları sınırlamak için aynı kavşakta iki plan değişikliği arasında en az **`40 s`** simülasyon süresi beklenir (`DECISION_COOLDOWN_SIM_SECONDS=40`).
5. **Uçtan Uca Gecikme Ölçümü:** `simulator` servisi `traffic.decisions` akışını bloklamasız (`poll(timeout_ms=0)`) okuyarak `traci.trafficlight.setProgram()` çağrısını uygular ve `e2e_latency_ms = applied_at_ms - produced_at_ms` değerini ClickHouse `control_decisions` tablosuna kaydeder.

---

## 5. Deneysel Tasarım

Adil karşılaştırma sağlamak amacıyla tüm deneyler `scripts/run_experiments.py` ile otomatik ve eşleştirilmiş biçimde yürütülmüştür:
- **Faktörler:** 3 senaryo (`normal`, `surge_1`, `surge_2`) × 2 kontrol yaklaşımı (`fixed`, `adaptive`) × 3 rastgele tohum (`42, 123, 2026`) = **18 deney koşumu**.
- **Sabit Tutulan Koşullar:** Aynı yol ağı (`network.net.xml`), senaryo başına aynı rota dosyası, aynı simülasyon süresi (`1200 s`), aynı adım gecikmesi (`SUMO_STEP_SLEEP=0.1 s`) ve aynı başlangıç koşulları.
- **Ölçülen Metrikler:**
  - *Trafik (SUMO `tripinfo` + ClickHouse `junction_metrics`):* Araç başı bekleme süresi (`avg_waiting_time_s`), kuyruk uzunluğu (`avg_queue_length`, `max_queue_length`), seyahat süresi (`avg_travel_time_s`), zaman kaybı (`avg_time_loss_s`), throughput (`throughput_veh_per_hour`), ortalama hız (`avg_speed_ms`), duruş sayısı (`avg_stops`).
  - *Sistem:* Uçtan uca karar gecikmesi (`avg/max e2e_latency_ms`), işlenen kayıt/saniye, pencere akışı sürekliliği (`720` beklenen satır/koşum = `120 pencere × 6 kavşak`), teleport sayısı.

---

## 6. Deney Sonuçları

### 6.1 Sistem ve Veri Akışı Performansı
| Metrik | Değer |
| --- | --- |
| Analiz Edilen Toplam Koşum | `18` (`9` sabit, `9` adaptif) |
| Spark Pencere Sürekliliği | `18 / 18` koşumda `720 / 720` satır (`%100` eksiksiz) |
| Toplam Teleport Sayısı | `0` |
| Ortalama Koşu Duvar Saati Süresi | `181.48 s` |
| Ortalama Ham Veri Akış Hızı (`sleep=0.1 s`) | `~39.92 kayıt/sn` |
| Ortalama Pencere Çıktı Hızı | `~3.99 satır/sn` |
| Genel Uçtan Uca Karar Gecikmesi (Adaptif) | Ortalama **`967.3 ms`**, Maksimum **`1956 ms`** |

### 6.2 Sabit Zamanlı vs Adaptif Kontrol Karşılaştırma Tablosu (3 Tohum Ortalama ± Std)

| Senaryo | Metrik | Sabit Zamanlı | Adaptif Kontrol | Değişim (%) |
| --- | --- | ---: | ---: | ---: |
| `normal` | Yola Çıkan Araç | `454.00 ± 0.00` | `454.00 ± 0.00` | `0.00%` |
| `normal` | Varışa Ulaşan Araç | `381.67 ± 3.79` | `377.33 ± 0.58` | `-1.14%` |
| `normal` | Bitmemiş Araç | `72.33 ± 3.79` | `76.67 ± 0.58` | `+5.99%` |
| `normal` | Throughput (araç/saat) | `1145.00 ± 11.36` | `1132.00 ± 1.73` | `-1.14%` |
| `normal` | Ort. Bekleme Süresi (s) | `42.04 ± 1.07` | `45.16 ± 0.81` | `+7.42%` |
| `normal` | Ort. Seyahat Süresi (s) | `145.85 ± 2.03` | `149.23 ± 1.07` | `+2.32%` |
| `normal` | Ort. Zaman Kaybı (s) | `62.11 ± 1.48` | `65.95 ± 0.90` | `+6.19%` |
| `normal` | Ort. Duruş Sayısı (duruş/araç) | `1.63 ± 0.03` | `1.64 ± 0.06` | `+1.02%` |
| `normal` | Ort. Hız (m/s) | `6.39 ± 0.08` | `6.21 ± 0.06` | `-2.76%` |
| `normal` | Ort. Kuyruk Uzunluğu (araç/kavşak) | `2.70 ± 0.04` | `2.95 ± 0.05` | `+9.26%` |
| `normal` | Tepe Kuyruk Uzunluğu (araç) | `21.00 ± 0.00` | `23.00 ± 0.00` | `+9.52%` |
| `surge_1` | Yola Çıkan Araç | `522.00 ± 1.00` | `541.00 ± 0.00` | `+3.64%` |
| `surge_1` | Varışa Ulaşan Araç | `432.67 ± 0.58` | `468.67 ± 2.31` | **`+8.32%`** |
| `surge_1` | Bitmemiş Araç | `89.33 ± 1.53` | `72.33 ± 2.31` | **`-19.03%`** |
| `surge_1` | Throughput (araç/saat) | `1298.00 ± 1.73` | `1406.00 ± 6.93` | **`+8.32%`** |
| `surge_1` | Ort. Bekleme Süresi (s) | `49.44 ± 1.02` | `46.33 ± 1.75` | **`-6.29%`** |
| `surge_1` | Ort. Seyahat Süresi (s) | `154.81 ± 0.62` | `153.38 ± 2.24` | **`-0.93%`** |
| `surge_1` | Ort. Zaman Kaybı (s) | `75.02 ± 0.83` | `73.48 ± 2.44` | **`-2.05%`** |
| `surge_1` | Ort. Duruş Sayısı (duruş/araç) | `1.82 ± 0.02` | `1.81 ± 0.07` | **`-0.73%`** |
| `surge_1` | Ort. Hız (m/s) | `5.72 ± 0.03` | `5.76 ± 0.08` | **`+0.76%`** |
| `surge_1` | Ort. Kuyruk Uzunluğu (araç/kavşak) | `3.61 ± 0.11` | `3.50 ± 0.10` | **`-3.15%`** |
| `surge_1` | Tepe Kuyruk Uzunluğu (araç) | `27.00 ± 0.00` | `23.67 ± 1.53` | **`-12.35%`** |
| `surge_2` | Yola Çıkan Araç | `541.00 ± 0.00` | `541.00 ± 0.00` | `0.00%` |
| `surge_2` | Varışa Ulaşan Araç | `403.00 ± 1.00` | `392.33 ± 2.52` | `-2.65%` |
| `surge_2` | Bitmemiş Araç | `138.00 ± 1.00` | `148.67 ± 2.52` | `+7.73%` |
| `surge_2` | Throughput (araç/saat) | `1209.00 ± 3.00` | `1177.00 ± 7.55` | `-2.65%` |
| `surge_2` | Ort. Bekleme Süresi (s) | `42.62 ± 0.63` | `45.96 ± 1.24` | `+7.82%` |
| `surge_2` | Ort. Seyahat Süresi (s) | `144.92 ± 1.40` | `147.33 ± 1.83` | `+1.66%` |
| `surge_2` | Ort. Zaman Kaybı (s) | `64.03 ± 1.06` | `67.27 ± 1.63` | `+5.06%` |
| `surge_2` | Ort. Duruş Sayısı (duruş/araç) | `1.61 ± 0.04` | `1.64 ± 0.06` | `+2.28%` |
| `surge_2` | Ort. Hız (m/s) | `6.32 ± 0.06` | `6.17 ± 0.08` | `-2.32%` |
| `surge_2` | Ort. Kuyruk Uzunluğu (araç/kavşak) | `4.59 ± 0.08` | `5.19 ± 0.09` | `+13.06%` |
| `surge_2` | Tepe Kuyruk Uzunluğu (araç) | `26.67 ± 0.58` | `31.00 ± 0.00` | `+16.25%` |

> **Ölçüm Metodolojisi Notu:** `Ort. Kuyruk Uzunluğu` (`avg_queue_length`) ve `Tepe Kuyruk Uzunluğu` (`max_queue_length`) değerleri ClickHouse `junction_metrics` tablosundaki 10 saniyelik pencere kayıtlarından elde edilmiştir. `junction_metrics.avg_waiting_time` kavşaktaki tüm şeritlerin anlık bekleme toplamını ifade ettiğinden, araç başı ortalama bekleme süresinde SUMO `tripinfo` çıktısından elde edilen `avg_waiting_time_s` metriği kullanılmıştır.

### 6.3 Senaryo Bazlı Kontrol Kararlılığı ve E2E Gecikme
| Senaryo | Ort. Plan Değişimi (6 Kavşak Toplam) | Ort. E2E Gecikme (ms) | Maks. E2E Gecikme (ms) |
| --- | ---: | ---: | ---: |
| `normal` | `92.3` | `922.3` | `1549` |
| `surge_1` | `85.7` | `882.8` | `1434` |
| `surge_2` | `72.0` | `1096.7` | `1956` |

### 6.4 Karşılaştırma Grafikleri ve Canlı İzleme Görselleri

![Ortalama Bekleme Süresi](../results/figures/waiting_time_comparison.png)
![Ortalama Kuyruk Uzunluğu](../results/figures/queue_length_comparison.png)
![Throughput Karşılaştırması](../results/figures/throughput_comparison.png)
![Ortalama Seyahat Süresi](../results/figures/travel_time_comparison.png)
![Ortalama Zaman Kaybı](../results/figures/time_loss_comparison.png)
![Ortalama Duruş Sayısı](../results/figures/stops_comparison.png)
![Ortalama Hız](../results/figures/speed_comparison.png)
![Uçtan Uca Karar Gecikmesi](../results/figures/e2e_latency_by_scenario.png)

### 6.5 Canlı İzleme Paneli (Grafana)

Aşağıdaki ekran görüntüleri, `surge_1` senaryosunda adaptif kontrol koşumu (`surge_1_adaptive_s42_exp_20261225_050716`) sırasında ClickHouse üzerinden beslenen *Adaptive Traffic Signal Control — Live Monitor* panosunu göstermektedir. Pano üzerinde 6 adaptif kavşağın anlık kuyruk, bekleme, ortalama hız değerleri, aktif sinyal planı geçiş çizelgesi, uçtan uca karar gecikmesi (`862 ms` ortalama) ve 89 adet kontrol kararının zaman çizelgesi izlenebilmektedir:

![Grafana Canlı İzleme Paneli — Üst Görünüm](../results/figures/grafana_dashboard.png)
![Grafana Canlı İzleme Paneli — Alt Görünüm](../results/figures/grafana_dashboard_decisions.png)

---

## 7. Tartışma ve Sonuç

### 7.1 Mimari ve Gerçek Zamanlı Sistem Değerlendirmesi
Geliştirilen boru hattı, 18 deney koşumunun tamamında tek bir pencere kaybı (`720/720`) veya simülasyon kilitlenmesi (`0 teleport`) yaşanmadan çalışmıştır. Kararların SUMO’dan telemetri üretilmesinden TraCI ile sinyal planının değiştirilmesine kadar geçen ortalama uçtan uca gecikmesi **`967.3 ms`** (maksimum `1956 ms`) olarak ölçülmüştür. 10 saniyelik pencere ve 40 saniyelik cooldown ölçeğinde ~1 saniyelik E2E gecikme, gerçek zamanlı sinyal uyarlaması için fazlasıyla yeterlidir.

### 7.2 Senaryo Bazlı Performans Farklılıklarının Analizi
1. **`surge_1` Senaryosunda Güçlü İyileşme:** Ana giriş koridorunda talebin 2.67 katına (`450 -> 1200 araç/saat`) çıktığı `surge_1` senaryosunda sabit zamanlı plan giriş kuyruğunu eritememiş ve araçların ağa girmesini dahi kısıtlamıştır (`departed=522` vs adaptif `541`). Adaptif kontrol baskın yöne `52 s` yeşil süre tanıyarak tüm planlanan araçların ağa girmesini sağlamış, throughput’u **`%+8.32`** artırmış, bitmemiş araç sayısını **`%-19.03`**, bekleme süresini **`%-6.29%`**, ortalama kuyruğu **`%-3.15%`** ve tepe kuyruğu **`%-12.35%`** düşürmüştür.
2. **`normal` Senaryoda Sık Geçiş ve Faz Sıfırlama Maliyeti:** `normal` senaryoda ortalama `92.3` plan değişimi (kavşak başına ~15.4 değişim) gözlenmiştir. `DECISION_MED_ENTER_QUEUE=1.5` eşiğinin normal trafik salınımlarına yakın olması ve `plan_low (22 s / 22 s)` çevriminin kısalığı, sarı/kırmızı geçiş kayıplarını artırmıştır. Ayrıca `traci.trafficlight.setProgram()` çağrısı mevcut fazı başa sıfırladığından, faz ortasında yapılan plan değişimleri ek bekleme (`+7.42%`) ve kuyruk (`+9.26%`) yaratmıştır.
3. **`surge_2` Senaryosunda Yerel Karar–Koridor Etkileşimi:** `surge_2` senaryosunda her kavşağın yalnızca kendi yerel kuyruğuna göre bağımsız karar vermesi (kavşaklar arası `offset` / yeşil dalga koordinasyonu olmaması), yukarı akış kavşağından yüksek debide salınan araçların aşağı akış kavşağında kırmızı faza yakalanmasına yol açmıştır. Bu durum ortalama kuyruk uzunluğunu (`+13.06%`) ve bekleme süresini (`+7.82%`) sabit planın gerisine çekmiştir.

### 7.3 Sonuç ve Gelecek Çalışmalar
Bu çalışma, büyük veri akış teknolojileri (Kafka + Spark + ClickHouse + Grafana) ile mikroskobik trafik simülasyonunun (SUMO + TraCI) düşük gecikmeli, tamamen konteynerize ve yeniden üretilebilir bir kapalı döngü mimaride birleştirilebileceğini deneysel olarak doğrulamıştır. Gelecek çalışmalarda:
- `traci.trafficlight.setProgram()` çağrısının faz bitimine hizalanması (phase-aligned switching),
- Normal trafik için daha yüksek `medium` giriş eşiği ve daha uzun `cooldown` kalibrasyonu,
- Komşu kavşakların kuyruk bilgisini hesaba katan koridor düzeyinde koordinasyonlu eşik kuralları
eklenerek adaptif kontrolün `normal` ve `surge_2` senaryolarında da sabit planı tutarlı biçimde geride bırakması sağlanabilir.
