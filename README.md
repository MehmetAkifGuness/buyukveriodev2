# Kafe Kasa ve Ödeme Analizi

Büyük Veri dersi final ödevi için sürekli kafe ödeme verilerini işleyen uygulama.

Veri akışı: Python Producer → Kafka → Python Consumer → Elasticsearch → Kibana.

## 1. adım: Altyapı

Bu adım Kafka, Elasticsearch ve Kibana servislerini hazırlar. Devamında producer,
consumer, hata düzeltme, 12 Query DSL sorgusu ve canlı dashboard kurulur.

### Gereksinim

Docker Desktop açık ve Linux containers modunda olmalıdır. Docker için en az
4 GB bellek ayırın. İlk çalıştırmada imajların indirilmesi zaman alabilir.

### Başlatma

Proje dizininde PowerShell ile:

```powershell
docker compose config --quiet
docker compose up -d --wait --wait-timeout 300
docker compose ps -a
```

`docker` komutu bulunamazsa Docker Desktop kurulumundan sonra terminali yeniden
açın. Alternatif olarak komutların başında `docker` yerine aşağıdaki ifadeyi kullanın:

```powershell
& 'C:\Program Files\Docker\Docker\resources\bin\docker.exe' compose version
```

`kafka-init`, Kafka hazır olunca `cafe.payments` topic'ini 3 partition ile oluşturur.
İşini bitirdiğinde `Exited (0)` görünmesi normaldir; diğer üç servis `healthy`
olmalıdır. Aynı başlatma komutunu tekrar çalıştırmak topic'i silmez.

### Kontrol

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic cafe.payments
Invoke-RestMethod http://localhost:9200
```

Kibana: <http://localhost:5601>

| Servis | Yerel adres |
| --- | --- |
| Kafka | `127.0.0.1:9092` |
| Elasticsearch | `http://localhost:9200` |
| Kibana | `http://localhost:5601` |

Bu yerel ödev ortamında kimlik doğrulama kapalıdır; servis portları yalnızca
`127.0.0.1` üzerinden erişime açılır. Veriler Docker volume'larında tutulur.

### Durdurma ve sorun inceleme

```powershell
docker compose stop
docker compose logs --tail 50 kafka elasticsearch kibana
```

## 2. adım: Ödeme üretimi ve Kafka Producer

Python 3.11 veya üzeri gerekir. Proje dizininde:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r producer/requirements.txt
.\.venv\Scripts\python.exe -m pip install -r consumer/requirements.txt
.\.venv\Scripts\python.exe producer/payment_producer.py
```

Producer varsayılan olarak saniyede bir ödeme gönderir; `Ctrl+C` ile durdurulur.
Ekrana yazılan her JSON kaydı için Kafka'dan gönderim onayı alınmıştır.

Kısa deneme için 10 kayıt gönderip çıkın:

```powershell
.\.venv\Scripts\python.exe producer/payment_producer.py --count 10 --interval 0.5
```

`--bootstrap-servers` ve `--topic` seçenekleriyle hedef değiştirilebilir.
Kafka bağlantısı veya gönderimi başarısız olursa program hata mesajıyla çıkar.

### Ödeme verisi

`producer/payment_generator.py` içindeki `generate_payment()` fonksiyonu her
çağrıldığında yeni bir işlem üretir. Her işlem tek ürün çeşidi ve 1–4 adet içerir;
çok ürünlü sepet bu aşamanın kapsamında değildir.

| Alan | Açıklama |
| --- | --- |
| `payment_id` | Benzersiz işlem kimliği; Kafka mesaj anahtarı |
| `timestamp` | İşlem zamanı, UTC |
| `register_id` | Üç örnek kasadan biri |
| `product_name`, `category` | Örnek menüden ürün ve kategorisi |
| `quantity`, `unit_price` | Adet ve TL cinsinden birim fiyat |
| `discount_amount`, `total_amount` | TL cinsinden indirim ve indirim sonrası tutar |
| `currency` | `TRY` |
| `payment_method` | `cash` veya `card` |
| `status` | `successful`, `failed` veya `cancelled` |

Para hesapları kuruş üzerinden yapılır; JSON'a TL olarak yazılır.
Başarısız ve iptal işlemlerinin tutarı işlem değeridir; ciro hesaplarında yalnızca
`successful` kayıtlar kullanılmalıdır. Producer varsayılan olarak geçerli kayıt
üretir; `--fault-rate 0.25` ile kayıtların yaklaşık %25'ine bir hata eklenir.

Kafka'daki kayıtları görmek için ayrı bir terminalde:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic cafe.payments --from-beginning --max-messages 10
```

Üretici ve consumer birim testleri:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

## 3. adım: Consumer ve uçtan uca kontrol

İlk kurulumda aşağıdaki komut 9 kontrollü senaryo gönderir, ayrı bir consumer
grubuyla işler, Elasticsearch sonuçlarını doğrular ve süreçten çıkar:

```powershell
.\.venv\Scripts\python.exe -m scripts.verify_pipeline
```

Bu adım `cafe-payments` ve `cafe-payments-rejected` indekslerini mapping'leriyle
oluşturur. Sonuç ve ham/düzeltilmiş örnekler `docs/validation-examples.json`
dosyasına yazılır. Doğrulama verileri inceleme için indekslerde bırakılır.

Consumer'ı ayrı bir terminalde sürekli çalıştırmak için:

```powershell
.\.venv\Scripts\python.exe -m consumer.payment_consumer
```

Consumer eksik/yanlış toplamı hesaplar, sayı biçimlerini ve ödeme yöntemi adlarını
düzeltir. Sonuçlara `quality_status` (`CLEAN` / `REPAIRED`) ve `repairs` ekler.
Negatif adet, geçersiz fiyat veya eksik işlem zamanı gibi güvenle düzeltilemeyen
kayıtlar ham içerik ve hata nedeni ile `cafe-payments-rejected` indeksine alınır.
Eksik ödeme yöntemi, fiyat, indirim veya işlem zamanı tahmin edilmez.

Elasticsearch yazımı başarılı olmadan Kafka offset'i ilerletilmez. Yazım hatası
programı durdurur; aynı komutla yeniden başlatıldığında son commit'ten devam eder.
Geçerli kaydın belge kimliği `payment_id`, reddedilen kaydınki topic/partition/offset
olduğu için yeniden işleme mükerrer belge üretmez. Bu, Kafka ile Elasticsearch
arasında atomik işlem değil, en az bir kez işleme ve idempotent yazımdır.

## 4. adım: 12 Elasticsearch Query DSL sorgusu

```powershell
.\.venv\Scripts\python.exe -m scripts.run_queries
```

- Kaynak sorgular: `es/queries.json`.
- Çalıştırılmış yanıtlar: `docs/query-results.json`.
- Kibana Dev Tools Console'a yapıştırılabilir sürüm: `es/queries.http`.

Sorgular `term`, `range`, Türkçe analizörlü `match`, `bool`, `avg`, `sum`,
`terms`, alt aggregation, `date_histogram`, `stats` ve sıralama örneklerini kapsar.
Ciro, satış adedi ve ortalama ödeme sorguları yalnızca başarılı ödemeleri kullanır.

## 5. adım: Kibana ve canlı demo

İndeksler oluştuktan sonra:

```powershell
.\.venv\Scripts\python.exe -m kibana.setup_kibana
.\.venv\Scripts\python.exe -m scripts.run_demo
```

İlk komut iki Data View, kayıtlı Discover görünümü ve 8 panelli dashboard kurar.
Kurulum tekrar çalıştırıldığında bu projeye ait aynı kimlikli Kibana nesnelerini
günceller. Kibana üzerinden üretilen dışa aktarım `kibana/saved-objects.ndjson`
dosyasında tutulur.

İkinci komut producer ile consumer'ı birlikte başlatır; yaklaşık %25 hatalı veri
üretir. `Ctrl+C` her iki süreci durdurur. Ayrı terminallerde producer/consumer
zaten çalışıyorsa eşzamanlı ikinci bir demo başlatmayın.

- [Canlı dashboard](http://localhost:5601/app/dashboards#/view/cafe-live-dashboard)
- [Kayıtlı Discover görünümü](http://localhost:5601/app/discover#/view/cafe-payments-discover)
- Data View: `Kafe Ödemeleri`, indeks: `cafe-payments`, zaman alanı: `timestamp`.
- Reddedilenler için Data View: `Kafe Reddedilen Kayıtlar`.

Dashboard son 15 dakikayı gösterir ve 5 saniyede bir yenilenir. Akış uzun süre
kapalı kaldıysa zaman aralığını genişletin veya demoyu başlatın.
Discover'da da zaman seçicisinden 5 saniyelik otomatik yenilemeyi açabilirsiniz.
Kullanım ve KQL örnekleri: [kibana/README.md](kibana/README.md).

Sınırlı süreli demo:

```powershell
.\.venv\Scripts\python.exe -m scripts.run_demo --duration 60 --interval 0.5 --fault-rate 0.3
Get-Content logs/consumer.jsonl -Tail 10
```

Süreç çıktıları `logs/producer.jsonl`, `logs/consumer.jsonl`; hatalar
`logs/producer-errors.log`, `logs/consumer-errors.log` dosyalarına yazılır.
Demo yeniden başladığında bu günlükler yenilenir; Kafka/Elasticsearch verileri kalır.

## Teslim belgeleri

- [Final raporu](docs/final-report.md)
- [Uçtan uca doğrulama örnekleri](docs/validation-examples.json)
- [12 sorgunun sonuçları](docs/query-results.json)
- [Dashboard ekran görüntüsü](docs/screenshots/dashboard.png)
- [Canlı yenileme sonrası görüntü](docs/screenshots/dashboard-live.png)
- [Discover ekran görüntüsü](docs/screenshots/discover.png)
- [Tarayıcı ve canlı yenileme kontrolü](docs/browser-verification.json)

Bu uygulama yerel ders demosudur. Bir ödeme servisine bağlanmaz ve gerçek kart
bilgisi içermez. Her olay tek ürün çeşidi içeren bir ödeme girişimidir.

## Klasörler

- `producer/`: Ödeme üreten fonksiyon ve Kafka producer.
- `consumer/`: Veriyi kontrol etme, düzeltme, reddetme ve indeksleme.
- `es/`: İndeks mapping'leri ve 12 Query DSL sorgusu.
- `kibana/`: Data View ve dashboard kurulum kodu ve dışa aktarım.
- `scripts/`: Sorgu çalıştırma, uçtan uca doğrulama ve demo.
- `tests/`: Veri üretimi, doğrulama ve offset güvenliği testleri.
- `docs/`: Rapor, sonuçlar ve ekran görüntüleri.

## Kurulum kaynakları

- [Apache Kafka Docker örneği](https://github.com/apache/kafka/tree/3.9.2/docker/examples)
- [Elasticsearch Docker kurulumu](https://www.elastic.co/guide/en/elasticsearch/reference/8.19/docker.html)
- [Kibana Docker kurulumu](https://www.elastic.co/guide/en/kibana/8.19/docker.html)
