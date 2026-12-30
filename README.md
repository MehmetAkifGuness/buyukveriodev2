# Kafe Kasa ve Ödeme Analizi

Büyük Veri final ödevi: kafe ödeme simülasyonu → Kafka → Consumer → Elasticsearch → Kibana.

## Dosya yapısı

```text
buyukveri/
├── kafe_sunumu.ipynb      # Sunum: veri üretimi, producer, consumer, sorgular, Kibana
├── producer.py            # Rastgele kafe ödemeleri → Kafka
├── consumer.py            # Kafka → doğrulama/düzeltme → Elasticsearch
├── docker-compose.yml     # Kafka, Elasticsearch, Kibana
├── requirements.txt       # Uygulama ve Jupyter bağımlılıkları
├── README.md
├── CALISMA_REHBERI.md
└── yardimci/              # Mapping, sorgular, kurulum, geçmiş yükleme, test ve raporlar
```

Sunum dosyası doğrudan kök dizindedir. `yardimci/` altındaki araçlar mevcut
kurulum ve geçmiş veri işlemleri için korunmuştur. `.venv/`, `__pycache__/` ve
`logs/` çalışırken oluşan yerel dosyalardır.

## Öğrenilecek iki ana dosya

| Dosya | Ne yapıyor? |
| --- | --- |
| [producer.py](producer.py) | Ödeme oluşturur, kontrollü hata ekler, JSON mesajını Kafka'ya gönderir. |
| [consumer.py](consumer.py) | Kafka'dan okur, alanları doğrular/düzeltir, Elasticsearch'e yazar ve ardından offset'i commit eder. |

Producer dosyasında sırasıyla `generate_payment()`, `inject_fault()` ve `run()`;
consumer dosyasında `normalize_payment()`, `prepare_record()`, `consume_record()` ve
`run()` incelenebilir. Fonksiyonlar aynı davranışla iki dosyada toplanmıştır.

Ödeme tek ürün çeşidi ve 1–4 adet içerir. Fiyatlar örnek menüye aittir; gerçek
ödeme alınmaz, müşteri/kart bilgisi kullanılmaz. Para hesapları kuruş üzerinden
yapılır, JSON'da TL olarak gönderilir. Başarısız/iptal girişimler ciroya eklenmez.

## Kurulum

Python 3.11+ ve Linux containers modunda çalışan Docker Desktop gerekir.
Docker için en az 4 GB bellek ayırın. Proje dizininde PowerShell ile:

```powershell
docker compose up -d --wait --wait-timeout 300
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Sanal ortam zaten varsa yeniden oluşturmak gerekmez. `docker` komutu bulunamazsa
terminali yeniden açın veya tam yolunu kullanın:

```powershell
& 'C:\Program Files\Docker\Docker\resources\bin\docker.exe' compose ps -a
```

Kafka `127.0.0.1:9092`, Elasticsearch `http://localhost:9200`, Kibana
`http://localhost:5601` adresindedir. `kafka-init` topic oluşturup `Exited (0)` ile
çıkar; diğer üç servisin `healthy` olması beklenir.

## Çalıştırma: iki terminal

Birinci terminalde consumer:

```powershell
.\.venv\Scripts\python.exe consumer.py
```

İkinci terminalde producer:

```powershell
.\.venv\Scripts\python.exe producer.py
```

Consumer gerektiğinde mapping'leri kullanarak iki indeksi oluşturur. Producer
0,5 saniyelik aralıkla yaklaşık saniyede 2 kayıt ve %10 kontrollü hata hedefler;
gönderim onay gecikmesi gerçek hızı etkiler.
Her iki terminalde `Ctrl+C` ile durdurabilirsiniz. Producer'ı seçenek vermeden
başlatmak bu varsayılanları kullanır. `--fault-rate 0` hatalı veri üretimini kapatır.

Kısa gönderim örneği:

```powershell
.\.venv\Scripts\python.exe producer.py --count 10 --interval 0.5
```

İki süreci tek komutla yöneten isteğe bağlı yardımcı:

```powershell
.\.venv\Scripts\python.exe -m yardimci.scripts.run_demo
```

Bu yardımcıyı iki terminaldeki süreçler zaten çalışırken ayrıca başlatmayın.
`--duration 60` ile bir dakikada durur; süre verilmezse `Ctrl+C`'ye kadar çalışır.
Yardımcı çıktıları `logs/producer.jsonl`, `logs/consumer.jsonl` ve ayrı hata
günlüklerindedir; yeni demo bu günlükleri yeniler.

## Consumer'ın önemli kuralları

- Eksik/yanlış toplam, geçerli adet × fiyat − indirim ile tekrar hesaplanır.
- Sayısal metinler ve nakit/kart yazımları standartlaştırılır.
- Eksik tarih, negatif adet veya bilinmeyen yöntem tahmin edilmez; ham mesaj ve
  neden ile `cafe-payments-rejected` indeksine alınır.
- Geçerli kayıtlar `cafe-payments` indeksine CLEAN veya REPAIRED olarak yazılır.
- Canlı consumer her kaydı `client.index()` ile tek tek yazar, ardından offset'i
  commit eder. `--batch-size 1` varsayılandır. Geçmiş yükleme açıkça 500'lük bulk
  modu seçer; bu modda batch'in tamamı başarılı olmadan commit yapılmaz.
- Sabit belge kimlikleri yeniden işlemede mükerrer belgeyi önler. Bu, Kafka ile
  Elasticsearch arasında atomik exactly-once işlem değildir.

## Jupyter ile anlatım

```powershell
.\.venv\Scripts\python.exe -m jupyterlab kafe_sunumu.ipynb
```

[Notebook](kafe_sunumu.ipynb) içindeki Python 3 kernel'ini seçin.
Eski dosya yapısıyla açık bir notebook varsa önce **Kernel → Restart Kernel**
seçin; sonra hücreleri yeniden çalıştırın. Böylece eski modül import'ları bellekte kalmaz.
`Shift+Enter` ile sırayla veya Run → Run All Cells ile çalıştırın. Notebook aynı
iki kök dosyadan fonksiyon çağırır; ayrı bir iş kuralı uygulaması içermez.
Notebook sade bir sırayı izler: veri üretimi → producer → consumer → mapping →
12 sorgu → Kibana. Producer ve consumer kodları çalışan iki kök dosyadan okunarak
gösterilir. Kod değişikliği ilgili `.py` dosyasında yapılır; akış yeniden başlatılır.

Sunum öncesi ayrı terminalde `python -m yardimci.scripts.run_demo` başlatıp bu terminali
sunum bitene kadar açık bırakın. Notebook mevcut akışı 5 saniye izler; ikinci
sürekli süreç başlatmaz ve açık akışı durdurmaz. Ayrıca toplamı eksiltilmiş bir
örneği Kafka'ya gönderip aynı kimliğin düzeltilmiş Elasticsearch belgesini okur.
Kibana bölümünde verilen bağlantılarla Discover ve canlı grafikleri tarayıcıda
gösterin; yapılandırma kontrol tablosu bu gösterimin yerine geçmez.
Geçmiş veri yükleme özeti sonda bulunur. Sunum kısa teknik açıklamalar, kod ve
sonuçlardan oluşur. Ayrıntılı çalışma soruları CALISMA_REHBERI.md dosyasında,
test komutu bu README'nin testler bölümündedir.

## Elasticsearch sorguları ve Kibana

```powershell
.\.venv\Scripts\python.exe -m yardimci.scripts.run_queries
.\.venv\Scripts\python.exe -m yardimci.kibana.setup_kibana
```

İlk komut indekslerde veri olduktan sonra 12 Query DSL sorgusunu çalıştırır:
`term`, `range`, `match`, `bool`, `avg`, `sum`, `terms`, `date_histogram`, `stats`.
Kaynak [yardimci/es/queries.json](yardimci/es/queries.json), gerçek sonuçlar
[yardimci/docs/query-results.json](yardimci/docs/query-results.json), Console sürümü
[yardimci/es/queries.http](yardimci/es/queries.http) dosyasındadır.

İkinci komut iki Data View, Discover görünümü ve iki dashboard kurar. Bu projeye
ait aynı kimlikli nesneleri günceller; elle yapılan aynı panel değişikliklerini
tanımlara geri döndürür. Dışa aktarım `yardimci/kibana/saved-objects.ndjson` içindedir.

- [Canlı dashboard](http://localhost:5601/app/dashboards#/view/cafe-live-dashboard): son 15 dakika, 5 saniyelik yenileme.
- [Geçmiş dashboard](http://localhost:5601/app/dashboards#/view/cafe-history-dashboard): son tamamlanmış 30 gün, saatlik ciro.
- [Discover](http://localhost:5601/app/discover#/view/cafe-payments-discover).

Data View'lar `Kafe Ödemeleri` ve `Kafe Reddedilen Kayıtlar`; zaman alanı
`timestamp`'tir. Geçerli kayıtta işlem zamanı, reddedilende reddetme zamanıdır.
Detaylar ve KQL örnekleri: [yardimci/kibana/README.md](yardimci/kibana/README.md).

## 100.000 geçmiş veri korunuyor

Veriler Docker volume'larında saklanır. Kodun iki dosyada toplanması kayıtları
silmez. Tamamlanan yükleme raporu [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json):
88.041 CLEAN, 7.955 REPAIRED, 4.004 REJECTED; toplam 100.000 olay. Diğer deneme
ve canlı kayıtlar bu sayıya eklenir. Bu veri gerçek tarihsel satış değil,
son tamamlanmış 30 güne dağıtılmış simülasyondur.

Geçmiş yükleme **bir defalık yardımcı işlemdir**, normal sunum için tekrar gerekmez.
Yeni bir bilgisayarda veri henüz yoksa:

```powershell
.\.venv\Scripts\python.exe -m yardimci.scripts.load_history --output logs/yeni-gecmis-yukleme.json
```

Var olan rapor yolu yeniden veri eklemeyi engeller. Farklı rapor yolu yeni topic,
grup ve kimliklerle ek veri üretir; önceki yüklemenin aynısını tekrar etmez.
Geçmiş yardımcı `yardimci/scripts/historical_payments.py` iki ana dosyanın dışındaki tek
seferlik tarih dağılımını yönetir. Veriler GitHub'da değil Docker volume'larındadır.

## Testler ve çalışma rehberi

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s yardimci/tests -v
```

Gerçek Kafka/Elasticsearch üzerinde kontrollü doğrulama gerekiyorsa
`python -m yardimci.scripts.verify_pipeline` kullanılabilir; 9 yeni örnek üretir ve
`yardimci/docs/validation-examples.json` dosyasını günceller.

- [136 soruluk çalışma rehberi](CALISMA_REHBERI.md): yeni dosya ve satır konumlarıyla.
- [Final raporu](yardimci/docs/final-report.md).
- [Dashboard ekran görüntüleri](yardimci/docs/screenshots/).

`yardimci/scripts/`, `yardimci/tests/` ve `yardimci/kibana/` altındakiler yardımcı araçlardır. Ana akışı
anlatmak için önce **producer.py → Kafka → consumer.py** sırasını öğrenin.

Bu yerel ders kurulumunda kimlik doğrulama kapalıdır; portlar yalnız localhost'a
bağlıdır. Kafka tek broker/RF=1, uygulama indeksleri tek shard/replica=0 kullanır.
Volume saklama, çok makineli yedeklilik veya yedekleme garantisi değildir.
