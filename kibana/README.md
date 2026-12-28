# Kibana Data View, Discover ve Canlı Dashboard Rehberi

Bu rehber, `crypto-candles-1m` Elasticsearch indeksinin Kibana üzerinde izlenmesi ve canlı yenilenen bir dashboard ile görselleştirilmesi için izlenen adımları içerir.

## 1. Erişim Bilgileri

- **Kibana UI:** `http://localhost:5601`
- **Elasticsearch:** `http://localhost:9200`
- **İndeks Adı:** `crypto-candles-1m`
- **Zaman Alanı:** `open_time`

## 2. Data View Oluşturma

### API ile (Otomatik)

```powershell
curl.exe -s -X POST "http://localhost:5601/api/data_views/data_view" `
  -H "Content-Type: application/json" `
  -H "kbn-xsrf: true" `
  -d '{"data_view":{"id":"crypto-candles-1m-dv","title":"crypto-candles-1m","name":"Crypto 1m Candles","timeFieldName":"open_time"}}'
```

Doğrulama:

```powershell
curl.exe -s "http://localhost:5601/api/data_views/data_view/crypto-candles-1m-dv"
```

### UI ile (Manuel)

1. Kibana sol menüden **Stack Management → Data Views → Create data view** yolunu izleyin.
2. **Name:** `Crypto 1m Candles`
3. **Index pattern:** `crypto-candles-1m`
4. **Timestamp field:** `open_time`
5. **Save data view to Kibana** butonuna tıklayın.

## 3. Discover ile Canlı Akış İzleme

1. Sol menüden **Analytics → Discover** ekranını açın ve Data View olarak **Crypto 1m Candles** (`crypto-candles-1m`) seçin.
2. Sağ üstteki zaman seçiciden **Last 15 minutes** veya **Last 1 hour** aralığını seçin (`open_time` eksenine göre filtrelenir).
3. Aynı zaman seçici menüsünün alt kısmındaki **Refresh every** alanına **`5` veya `10` seconds** girip **Start** butonuna tıklayın.
4. Sütun listesine şu alanları ekleyerek canlı güncellemeleri rahatça izleyebilirsiniz: `symbol`, `open`, `high`, `low`, `close`, `volume`, `quote_volume`, `is_closed`, `data_quality`, `repairs`.

### Yararlı KQL Filtreleri

- Yalnızca onarılan mumlar: `data_quality: "REPAIRED"`
- Onarım detayı içerenler: `repairs: *`
- Kapanmış BTCUSDT mumları: `symbol: "BTCUSDT" and is_closed: true`
- Temiz kayıtlar: `data_quality: "CLEAN"`

## 4. Canlı Dashboard ve Panel Listesi

Dashboard URL'si (API ile oluşturulduktan sonra):

`http://localhost:5601/app/dashboards#/view/crypto-candles-1m-dashboard`

Canlı yenileme varsayılan olarak **10s** (`refreshInterval: 10000 ms`, `timeFrom: now-1h`, `timeTo: now`) olarak ayarlanmıştır. İstenirse sağ üstten **`5s`** olarak değiştirilebilir.

### Panel Düzeni (4 Temel Kategori)

1. **Metric (KPI Kartları):**
   - **Total Candles (`count`):** İndeksteki toplam mum dokümanı sayısı.
   - **Total Quote Volume (`sum`):** `quote_volume` alanının toplamı.
2. **Line / XY Chart:**
   - **Average Close Price by Symbol:** X ekseni `open_time` (`date_histogram`), Y ekseni `avg(close)`, kırılım (`Break down by`) `symbol`.
3. **Donut / Pie Chart:**
   - **Data Quality Ratio:** `data_quality` (`CLEAN` vs `REPAIRED`) dağılımı (`count`).
4. **Data Table:**
   - **Candles by Symbol & Closed Status:** Satırlar `symbol` ve `is_closed`, metrik `count`.

> **Not:** Dashboard'u UI üzerinden sıfırdan oluşturmak için **Analytics → Dashboard → Create dashboard → Create visualization (Lens)** yolunu izleyerek yukarıdaki 4 panel grubunu oluşturup kaydedebilir ve sağ üstten **Refresh every `5s` / `10s`** ayarını aktif edebilirsiniz.

## 5. Canlı Akış Testi

İki ayrı terminalde Producer ve Consumer'ı aynı anda çalıştırın:

```powershell
# Terminal 1 — Consumer (canlı indeksleme)
.\.venv\Scripts\python.exe consumer/candle_consumer.py --batch-size 10

# Terminal 2 — Producer (simüle 1m mum + %20 hata enjeksiyonu)
.\.venv\Scripts\python.exe producer/candle_producer.py --mock --inject-faults 0.2
```

Discover ve Dashboard ekranları `5s` / `10s` içinde yeni ve güncellenen (`is_closed`, `data_quality`) mumları otomatik olarak gösterecektir.

## 6. Saved Objects Export Notu

Yerel ortamda Data View ve Dashboard nesnelerinin export edilebilir olduğunu doğrulamak için:

```powershell
curl.exe -s -X POST "http://localhost:5601/api/saved_objects/_export" `
  -H "Content-Type: application/json" `
  -H "kbn-xsrf: true" `
  -d '{"type":["index-pattern","dashboard"]}'
```

Farklı ortamlarda ID çakışması yaratmaması için Saved Objects export `.ndjson` çıktısı repoya eklenmemiştir.
