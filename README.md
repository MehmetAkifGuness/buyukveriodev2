# Kripto 1m Mum (OHLCV) Büyük Veri Hattı

Bu proje, Büyük Veri final ödevi kapsamında geliştirilen uçtan uca gerçek zamanlı bir kripto 1 dakikalık mum (`OHLCV`) veri hattıdır: **Kafka (KRaft) → Elasticsearch → Kibana**.

Depo: `https://github.com/MehmetAkifGuness/buyukveriodev2.git`

## 1. Mimari Özeti

```mermaid
flowchart LR
    P["Producer (Binance WS / --mock + Fault Injection)"] -->|"key=symbol, acks=all, idempotent"| K["Kafka 3.8.0 (KRaft, crypto.candles.1m, 3 partition)"]
    K -->|"auto_offset_reset=earliest, manual commit"| C["Consumer (Validation + Repair + Bulk Upsert)"]
    C -->|"_id=doc_id, dynamic: strict"| E["Elasticsearch 8.15.2 (crypto-candles-1m)"]
    E -->|"Data View: open_time"| B["Kibana 8.15.2 (Discover & Live Dashboard)"]
```

| Servis | Container | İmaj | Port | Rol |
|---|---|---|---|---|
| **Kafka (KRaft)** | `kafka-broker` | `apache/kafka:3.8.0` | `9092` | Zookeeper'sız mesaj kuyruğu (`crypto.candles.1m`, 3 partition, RF=1) |
| **Elasticsearch** | `es-node` | `docker.elastic.co/elasticsearch/elasticsearch:8.15.2` | `9200` | `dynamic: "strict"` şemalı 1m mum deposu (`es_data` kalıcı volume) |
| **Kibana** | `kibana-ui` | `docker.elastic.co/kibana/kibana:8.15.2` | `5601` | Discover, Data View ve 10 sn yenilemeli canlı Dashboard |

## 2. Klasör Yapısı

```text
buyukveri/
├── docker-compose.yml            # Kafka (KRaft), Elasticsearch, Kibana altyapısı
├── .gitignore                    # .venv, __pycache__, *.pyc, .env, es_data vb.
├── README.md                     # Bu doküman
├── es/
│   ├── mapping.json              # crypto-candles-1m indeksi için 17 alanlı strict mapping
│   └── queries.ndjson            # Ödev kapsamındaki 10 Query DSL sorgusu
├── producer/
│   ├── requirements.txt          # kafka-python==3.0.13, websockets==13.1
│   └── candle_producer.py        # Binance WS / --mock + hata enjeksiyonlu Kafka producer
├── consumer/
│   ├── requirements.txt          # kafka-python==3.0.13, elasticsearch==8.15.1
│   └── candle_consumer.py        # Doğrulama, onarım ve idempotent ES bulk indexer
├── kibana/
│   └── README.md                 # Data View, Discover ve Live Dashboard kurulum rehberi
└── docs/
    └── final-report-draft.md     # Final ödev raporu taslağı ve teslim kontrol listesi
```

## 3. Sıfırdan Çalıştırma Adımları (Windows PowerShell)

### 3.1. Altyapıyı Başlatma

```powershell
docker compose config -q
docker compose up -d
docker compose ps
curl.exe -s http://localhost:9200
```

> **Not:** Windows PowerShell 5.1'de `curl`, `Invoke-WebRequest` alias'ıdır; doğrudan HTTP testi için `curl.exe` kullanın.

### 3.2. Kafka Topic Oluşturma ve Kontrol

```powershell
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic crypto.candles.1m --partitions 3 --replication-factor 1
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic crypto.candles.1m
```

### 3.3. Elasticsearch Mapping Yükleme

```powershell
curl.exe -s -X PUT "http://localhost:9200/crypto-candles-1m" -H "Content-Type: application/json" --data-binary "@es/mapping.json"
curl.exe -s "http://localhost:9200/crypto-candles-1m/_mapping"
curl.exe -s "http://localhost:9200/_cat/indices/crypto-candles-1m?v"
```

> **Not:** PowerShell 5.1'de `@` karakterinin splatting olarak yorumlanmaması için `"@es/mapping.json"` ifadesini çift tırnak içinde kullanın.

### 3.4. Python Sanal Ortam (`.venv`) Kurulumu

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r producer/requirements.txt -r consumer/requirements.txt
```

### 3.5. Producer Çalıştırma

Simüle 1m mum + kontrollü hata enjeksiyonu (`--mock`):

```powershell
.\.venv\Scripts\python.exe producer/candle_producer.py --symbols BTCUSDT ETHUSDT SOLUSDT --mock --inject-faults 0.2
```

Canlı Binance WebSocket modu (`wss://stream.binance.com:9443/stream?streams=...`):

```powershell
.\.venv\Scripts\python.exe producer/candle_producer.py --symbols BTCUSDT ETHUSDT SOLUSDT --inject-faults 0.15
```

Ortam değişkenleri: `KAFKA_BOOTSTRAP` (varsayılan `localhost:9092`), `KAFKA_TOPIC` (varsayılan `crypto.candles.1m`). Kısa test için opsiyonel `--duration <saniye>` ve `--mock-interval <saniye>` kullanılabilir.

### 3.6. Consumer Çalıştırma

Ayrı bir terminalde:

```powershell
.\.venv\Scripts\python.exe consumer/candle_consumer.py --batch-size 25
```

Test amaçlı sınırlı çalıştırma için `--max-batches 1` ve demo görünürlüğünü kapatmak için `--no-refresh` kullanılabilir.
Ortam değişkenleri: `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID` (`es-candle-indexer-v1`), `ES_URL` (`http://localhost:9200`), `ES_INDEX` (`crypto-candles-1m`).

### 3.7. 10 Query DSL Sorgusunu Doğrulama

```powershell
.\.venv\Scripts\python.exe -c "import json, urllib.request; lines=[l.strip() for l in open('es/queries.ndjson', encoding='utf-8') if l.strip() and not l.strip().startswith('#')]; [print(f'Q{i}: HTTP', urllib.request.urlopen(urllib.request.Request('http://localhost:9200/crypto-candles-1m/_search', data=l.encode('utf-8'), headers={'Content-Type':'application/json'}, method='POST')).status) for i, l in enumerate(lines, 1)]"
```

### 3.8. Kibana Erişim URL'leri

- **Kibana Ana Sayfa:** `http://localhost:5601`
- **Discover:** `http://localhost:5601/app/discover` (Data View: `Crypto 1m Candles`, zaman alanı: `open_time`, yenileme: `5s` / `10s`)
- **Live Dashboard:** `http://localhost:5601/app/dashboards#/view/crypto-candles-1m-dashboard`

Detaylı Data View API/UI kurulumu, KQL filtreleri, panel açıklamaları ve Saved Objects export notu için [kibana/README.md](kibana/README.md) dosyasına bakın.

## 4. Sürüm ve Uyumluluk Notları

- **`kafka-python==3.0.13`:** Ortamdaki Python `3.13.15` ile `kafka-python==2.0.2` uyumsuzdur (`ModuleNotFoundError: No module named 'kafka.vendor.six.moves'`) ve `enable_idempotence=True` parametresini desteklemez. Bu nedenle hem `producer/requirements.txt` hem `consumer/requirements.txt` içinde Python 3.13 + idempotence destekleyen **`kafka-python==3.0.13`** sürümüne sabitlenmiştir.
- **`elasticsearch==8.15.1` (istemci) vs Elasticsearch `8.15.2` (sunucu):** PyPI'da `elasticsearch==8.15.2` sürümü bulunmamaktadır (`8.15.x` serisi `8.15.1`'de bitip `8.16.0`'a geçer). `8.15.1` istemcisi `8.15.2` sunucu API'siyle tam uyumlu şekilde doğrulanmıştır.
- **`match` sorgusu ve `keyword` alan davranışı:** `es/mapping.json` içinde `text` tipinde alan bulunmadığından `es/queries.ndjson` dosyasındaki 2. (`match`) sorgusu `keyword` tipindeki `exchange` alanı üzerinde çalışır; `keyword` analyzer nedeniyle tam metin tokenizasyonu yerine tam eşleşme gibi davranır.
- **`DeprecationWarning`:** `kafka-python==3.0.13`, lambda/callable serializer kullanıldığında `kafka.serializer.Serializer` alt sınıfı öneren zararsız bir uyarı verir; veri akışını etkilemez.

## 5. Bilinen Sınırlamalar ve Güvenlik Notu

- **Yerel demo yapılandırması:** `docker-compose.yml` içinde Elasticsearch `xpack.security.enabled=false` ve tek düğümlü (`discovery.type=single-node`, `number_of_replicas: 0`), Kafka ise `PLAINTEXT` olarak yapılandırılmıştır. Üretim ortamında TLS, SASL/ACL ve Elasticsearch kimlik doğrulama/yetkilendirme katmanları aktif edilmelidir.
- **Idempotent upsert ve `REPAIRED` görünürlüğü:** Consumer `_id = doc_id` (`{symbol}_{interval}_{open_time_ms}`) üzerinden upsert yaptığı için aynı 1 dakikalık mumda hatalı bir tick'in ardından temiz bir güncelleme gelirse ES'deki nihai doküman `CLEAN` olarak üzerine yazılır.
- **Canlı WebSocket erişimi:** Binance `wss://stream.binance.com:9443` bağlantısı internet/bölge erişimine bağlıdır; çevrimdışı test ve sunum demoları için `--mock` modu tercih edilebilir.
- **Saved Objects Export:** Ortamlar arası ID çakışması yaratmamak için Kibana export `.ndjson` dosyası repoya eklenmemiştir (`kibana/README.md` içinde export komutu verilmiştir).
