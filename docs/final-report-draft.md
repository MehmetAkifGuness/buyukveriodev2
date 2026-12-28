# Büyük Veri Final Ödevi — Rapor Taslağı

## 1. Proje Künyesi ve Mimari Genel Bakış

- **Konu:** Gerçek zamanlı kripto 1 dakikalık mum (`OHLCV`) veri hattı
- **Mimari:** `Binance WS / Mock Producer → Kafka (KRaft) → Consumer (Validation & Repair) → Elasticsearch → Kibana`
- **GitHub Deposu:** `https://github.com/MehmetAkifGuness/buyukveriodev2.git`
- **Kullanılan Teknolojiler:**
  - Apache Kafka `3.8.0` (KRaft modu, Zookeeper yok)
  - Elasticsearch `8.15.2` (tek düğüm, `dynamic: "strict"`)
  - Kibana `8.15.2` (Data View, Discover, Lens Dashboard)
  - Python `3.13.15` (`kafka-python==3.0.13`, `websockets==13.1`, `elasticsearch==8.15.1`)

Bu mimaride piyasa verileri (canlı Binance WebSocket veya simüle `--mock` modu) kontrollü hata enjeksiyonuyla Kafka'ya üretilir, Python tüketici tarafından şema/fizik kurallarına göre doğrulanıp onarılarak idempotent biçimde Elasticsearch'e yazılır ve Kibana üzerinde canlı olarak sorgulanıp görselleştirilir.

## 2. Veri Kaynağı ve Şema Tasarımı

Veri kaynağı olarak Binance `kline_1m` akışı (`wss://stream.binance.com:9443/stream?streams=...`) ve çevrimdışı demo/test için birebir aynı şemayı üreten `--mock` üreticisi kullanılmıştır.

Elasticsearch indeksi (`crypto-candles-1m`) [es/mapping.json](../es/mapping.json) ile aşağıdaki **17 alan** açıkça tanımlanarak ve **`dynamic: "strict"`** kullanılarak oluşturulmuştur (`number_of_shards: 1`, `number_of_replicas: 0` → tek düğümde `green` durum):

| Alan | ES Tipi | Açıklama |
|---|---|---|
| `event_id` | `keyword` | Her Kafka mesajı için benzersiz UUID |
| `doc_id` | `keyword` | Idempotent doküman anahtarı (`{symbol}_{interval}_{open_time_ms}`) |
| `exchange` | `keyword` | Borsa adı (`binance`) |
| `symbol` | `keyword` | İşlem çifti (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`) |
| `interval` | `keyword` | Mum aralığı (`1m`) |
| `open_time_ms` | `long` | Mum açılış zamanı (epoch ms) |
| `open_time` | `date` | Mum açılış zamanı (ISO-8601 UTC) |
| `close_time` | `date` | Mum kapanış zamanı (ISO-8601 UTC) |
| `open`, `high`, `low`, `close` | `double` | OHLC fiyatları |
| `volume` | `double` | Baz varlık işlem hacmi |
| `quote_volume` | `double` | Karşıt varlık (USDT) hacmi |
| `is_closed` | `boolean` | Mumun kapanıp kapanmadığı |
| `data_quality` | `keyword` | `RAW` (producer), `CLEAN` / `REPAIRED` (consumer) |
| `repairs` | `keyword` | Uygulanan onarım etiketleri dizisi |

`dynamic: "strict"` ayarı sayesinde tanımsız/ekstra alanların dinamik mapping patlamasına yol açması engellenir.

## 3. Kafka Üretimi ve Hata Enjeksiyonu

[producer/candle_producer.py](../producer/candle_producer.py) bileşeni:

- **Topic:** `crypto.candles.1m` (`PartitionCount: 3`, `ReplicationFactor: 1`)
- **Partitioning / Sıra Koruması:** Her mesaj `key = symbol` ile gönderilir; aynı sembolün tüm mum güncellemeleri aynı partition içinde sıralı kalır.
- **Güvenilir Üretim Ayarları:** `acks="all"`, `enable_idempotence=True`, `retries=5`, `linger_ms=50`, periyodik `flush()` (5 sn).
- **WebSocket Dayanıklılığı:** Bağlantı kopmalarında exponential backoff (`1s → 2s → 4s → 8s → 16s → 30s`).
- **Hata Enjeksiyonu (`--inject-faults`, varsayılan `0.15`):**
  1. `wick_inverted`: `high < low` fitil tutarsızlığı
  2. `negative_close`: negatif kapanış fiyatı
  3. `null_quote_volume`: `None` quote hacmi
  4. `bad_open_time`: `"INVALID_TIMESTAMP"` bozuk zaman string'i
- **Mock Modu (`--mock`):** Her 3 tick'te bir `is_closed=True` kapanan mum ve arada canlı güncellenen (`is_closed=False`) mumlar üretir.

## 4. Consumer Temizleme/Onarım ve Idempotent Upsert

[consumer/candle_consumer.py](../consumer/candle_consumer.py) bileşeni `auto_offset_reset="earliest"` ve `enable_auto_commit=False` ile çalışır. Her ham kayıt `repair_candle()` fonksiyonundan geçirilerek tam 17 alanlı temiz dokümana dönüştürülür:

| Kural | Koşul | Onarım / Etiket |
|---|---|---|
| `symbol` | Boş / `None` | `"UNKNOWN"` (`missing_symbol`) |
| `open_time`, `close_time` | Geçersiz ISO-8601 | UTC `now()` ISO-8601 (`invalid_open_time` / `invalid_close_time`) |
| `open`, `high`, `low`, `close` | `None` / bool / non-numeric / `<= 0` | Sembolün son geçerli `close` değeri, yoksa `1.0` (`invalid_<field>`) |
| Fitil tutarlılığı | `high < max(open, close)` veya `low > min(open, close)` | Gövde sınırına sıkıştırma (`clamped_high_to_body` / `clamped_low_to_body`) |
| `volume` | `None` / bool / non-numeric / `< 0` | `0.0` (`invalid_volume`) |
| `quote_volume` | `None` / bool / non-numeric / `< 0` | `round(close * volume, 4)` (`recomputed_quote_volume`) |
| `doc_id` | Eksik / boş | `{symbol}_{interval}_{open_time_ms}` (`missing_doc_id`) |
| `data_quality` | `repairs` boş / dolu | `"CLEAN"` / `"REPAIRED"` |

- **Idempotent Bulk Upsert:** `elasticsearch.helpers.bulk` ile `_op_type = "index"`, `_id = doc_id` kullanılır. Aynı dakikanın güncellenen mumları çoğalmadan mevcut doküman üzerine yazılır.
- **Hata Yönetimi ve Commit:** `raise_on_error=False` / `raise_on_exception=False` ile hatalı kayıtlar loglanır; transport hatası yoksa batch sonrasında manuel `consumer.commit()` çağrılır.

## 5. 10 Elasticsearch Query DSL Sorgusu

Tüm sorgular [es/queries.ndjson](../es/queries.ndjson) dosyasında yer almaktadır. Faz 4 doğrulamasında (o anki 9 dokümanlık indeks: `CLEAN=7`, `REPAIRED=2`) 10 sorgunun tamamı **HTTP 200** döndürmüştür:

| # | Sorgu Türü | Kullanılan Alan(lar) | HTTP | Faz 4 Doğrulama Çıktısı |
|---|---|---|---|---|
| 1 | `term` | `symbol` (`BTCUSDT`) | `200` | `hits.total=3` |
| 2 | `match` | `exchange` (`binance`) | `200` | `hits.total=9` *(aşağıdaki nota bakınız)* |
| 3 | `range` | `close` (`1000–100000`) | `200` | `hits.total=6` |
| 4 | `bool` (`must`+`filter`+`must_not`) | `exchange`, `is_closed`, `volume`, `symbol` | `200` | `hits.total=4` |
| 5 | `avg` aggregation | `close` | `200` | `avg_close=32921.31` |
| 6 | `sum` aggregation | `quote_volume` | `200` | `total_quote_volume=6410619.68` |
| 7 | `terms` aggregation | `symbol` | `200` | `BTCUSDT:3`, `ETHUSDT:3`, `SOLUSDT:3` |
| 8 | `date_histogram` (`1m`) | `open_time` | `200` | `18:23:3`, `18:24:3`, `18:34:3` |
| 9 | `filter` + `stats` | `is_closed:true` → `close` | `200` | `count=6`, `min=189.81`, `max=95547.14`, `avg=32928.20` |
| 10 | Çok seviyeli `terms`+`avg`/`sum` | `data_quality` → `close`, `quote_volume` | `200` | `CLEAN:7` (`avg=41813.33`), `REPAIRED:2` (`avg=1799.21`) |

> **Mapping / Sorgu Notu:** `es/mapping.json` içinde `text` tipinde alan bulunmadığından 2. sorgudaki `match` sorgusu `keyword` tipindeki `exchange` alanı üzerinde çalıştırılmıştır ve `keyword` analyzer nedeniyle tam eşleşme gibi davranmaktadır.

## 6. Kibana Discover ve Live Dashboard

Detaylı kurulum rehberi: [kibana/README.md](../kibana/README.md).

- **Data View:** `id = crypto-candles-1m-dv`, `title = crypto-candles-1m`, `name = Crypto 1m Candles`, `timeFieldName = open_time`.
- **Discover:** `open_time` ekseninde `Last 15 minutes` / `Last 1 hour` aralığı ve `5s` / `10s` auto-refresh ile canlı akış izlenebilir (`data_quality: "REPAIRED"`, `symbol: "BTCUSDT" and is_closed: true` gibi KQL filtreleriyle).
- **Dashboard (`crypto-candles-1m-dashboard`):** `http://localhost:5601/app/dashboards#/view/crypto-candles-1m-dashboard` (`refreshInterval: 10s`, `timeFrom: now-1h`):
  1. **Metric (`lnsMetric`):** `Total Candles (count)` ve `Total Quote Volume (sum)`
  2. **Line / XY Chart (`lnsXY`):** `open_time` ekseninde `avg(close)`, `symbol` kırılımı
  3. **Donut Chart (`lnsPie`):** `data_quality` (`CLEAN` vs `REPAIRED`) oranı
  4. **Data Table (`lnsDatatable`):** `symbol` × `is_closed` mum sayıları
- **Saved Objects Export Doğrulaması:** `POST /api/saved_objects/_export` → HTTP 200 (hem `index-pattern` hem `dashboard` doğrulandı; ID çakışması yaratmamak için repoya `.ndjson` export eklenmedi).

## 7. Doğrulama Bulguları (Faz 0–5 Özeti)

| Faz | Commit | Öne Çıkan Çıktı ve Doğrulama |
|---|---|---|
| **Faz 0 — Altyapı** | `4e7fb1d` | `docker compose config -q` OK; `kafka-broker`, `es-node` (`healthy`), `kibana-ui` ayakta; `curl.exe http://localhost:9200` → ES `8.15.2` |
| **Faz 1 — Şema & Topic** | `881d02b` | `crypto.candles.1m` (3 partition, RF=1) ve `crypto-candles-1m` (`dynamic: strict`, 17 alan, `green`) oluşturuldu |
| **Faz 2 — Producer** | `c747cb0` | `kafka-python==3.0.13` + `websockets==13.1`; idempotent producer (`ProducerId=0, epoch=0`); 15 mock mesaj & fitil hatası doğrulandı |
| **Faz 3 — Consumer** | `b79137f` | `elasticsearch==8.15.1`; `repair_candle` birim testi OK; 15 mesaj → 6 benzersiz `doc_id` (`CLEAN=13, REPAIRED=2` işlendi, ES hata=`0`) |
| **Faz 4 — Query DSL** | `75e4008` | 9 doküman (`CLEAN=7, REPAIRED=2`) üzerinde `es/queries.ndjson` içindeki **10/10 sorgu HTTP 200** |
| **Faz 5 — Kibana** | `4440976` | Data View & 5 panelli Dashboard OK; Kibana proxy üzerinden **15 doküman** (`CLEAN=10`, `REPAIRED=5`, `total_quote_volume=10,707,665.72`) doğrulandı |

## 8. Ekran Görüntüsü / Video Teslim Kontrol Listesi

- [ ] `docker compose ps` çıktısı (`kafka-broker`, `es-node` healthy, `kibana-ui` up)
- [ ] `kafka-topics.sh --describe --topic crypto.candles.1m` (3 partition, RF=1)
- [ ] `GET /crypto-candles-1m/_mapping` ve `GET /_cat/indices/crypto-candles-1m?v` (`green`)
- [ ] Producer (`--mock --inject-faults 0.2`) ve Consumer terminallerinin canlı akış ekran görüntüsü (`FAULT` + `Repaired` + `Committed batch` logları)
- [ ] `es/queries.ndjson` içinden en az birkaç (tercihen tüm 10) sorgunun HTTP 200 ve `aggregations` çıktısı
- [ ] Kibana **Discover** ekranında `open_time` ve `Refresh` (`5s`/`10s`) aktif canlı görünüm
- [ ] Kibana **Dashboard** (`http://localhost:5601/app/dashboards#/view/crypto-candles-1m-dashboard`) ekranında 4 panel grubunun tamamının render edilmiş hali
- [ ] Kısa demo videosu (producer + consumer çalışırken Kibana dashboard/discover otomatik yenilemesi)
- [ ] Güncel GitHub repo linki ve commit geçmişi kontrolü
