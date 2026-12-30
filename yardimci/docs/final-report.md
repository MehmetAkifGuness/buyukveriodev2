# Kafe Kasa ve Ödeme Verilerinin Gerçek Zamanlı Analizi

## Amaç ve veri kaynağı

Kafe kasasındaki ödeme girişimleri Python ile simüle edilir. Her saniye yeni bir
olay üretilir; tek olay tek ürün çeşidi ve 1–4 adet içerir. Ürünler örnek bir
menüden seçilir, gerçek müşteri veya kart bilgisi kullanılmaz. Para birimi TRY'dir.

Veri akışı:

```text
Python Producer → Kafka (cafe.payments, 3 partition)
                     ↓
               Python Consumer
                 ↙          ↘
       cafe-payments       cafe-payments-rejected
                 ↘          ↙
                 Elasticsearch → Kibana
```

Kafka 3.9.2 KRaft modunda, Elasticsearch ve Kibana 8.19.27 Docker Compose ile
çalıştırılır. Producer ve consumer Python 3.11+ kullanır. Kafka istemcisi
`kafka-python==3.0.13`, Elasticsearch istemcisi `elasticsearch==8.19.3` olarak sabittir.

## Veri modeli

İşlem kimliği, UTC zaman damgası, kasa, ürün, kategori, adet, birim fiyat, indirim,
toplam tutar, para birimi, ödeme yöntemi ve işlem durumu üretilir. Consumer ayrıca
`quality_status` ve `repairs` alanlarını ekler. Elasticsearch mapping'i `strict`
olarak tanımlıdır; alan tipleri otomatik tahmine bırakılmaz. Tutarlar kuruş üzerinden
hesaplanır, TL olarak aktarılır ve `scaled_float` (`scaling_factor: 100`) ile indekslenir.
Ürün adında Türkçe analizörlü `text` ve gruplama için `keyword` alt alanı vardır.

## Doğrulama, düzeltme ve hata yönetimi

| Örnek sorun | Consumer davranışı |
| --- | --- |
| Toplam eksik veya yanlış | Adet × birim fiyat − indirim ile yeniden hesaplama |
| Sayısal alanlar metin veya ondalık virgüllü | Sonlu, sınırlar içinde sayı doğrulaması ve dönüşüm |
| ` KART `, ` NAKİT ` | `card`, `cash` olarak standartlaştırma |
| Saat dilimli tarih | UTC ISO biçimine çevirme |
| Negatif/kesirli adet, geçersiz fiyat | Reddetme |
| Eksik zaman, bilinmeyen durum/yöntem | Reddetme; değer tahmin etmeme |
| Geçersiz JSON, UTF-8 veya boş mesaj | Ham içerik ve neden ile reddetme |

Producer `--fault-rate` ile kontrollü hatalar üretir. Düzeltilen kayıtlar REPAIRED,
değişiklik gerekmeyenler CLEAN olarak işaretlenir. Reddedilenler ayrı indekste
saklanır ve Discover'da incelenebilir. Bu indeks için zaman consumer'ın işlem zamanıdır.

Kafka mesaj anahtarı ve geçerli Elasticsearch belge kimliği `payment_id`'dir.
Consumer otomatik offset commit kullanmaz; ancak başarılı Elasticsearch yazımından
sonra ilgili partition'ın sonraki offset'ini commit eder. Elasticsearch yazımı
başarısızsa akış durur ve kayıt yeniden işlenebilir. Aynı kimlik ile yeniden yazım
mükerrer belge oluşturmaz. Reddedilen kayıtların kimliği topic/partition/offset'tir.
Uygulama en az bir kez teslim ve idempotent indeksleme sağlar; Kafka ve Elasticsearch
arasında atomik bir exactly-once işlem iddiası yoktur.

## Elasticsearch Query DSL

`yardimci/es/queries.json` içindeki 12 sorgu `python -m yardimci.scripts.run_queries` ile çalıştırılır.
Gerçek yanıtlar zaman bilgisiyle `yardimci/docs/query-results.json` dosyasındadır.
`yardimci/es/queries.http`, Kibana Dev Tools üzerinden aynı sorguların çalıştırılmasını sağlar.

| Sorgu | İncelenen bilgi | Tür |
| --- | --- | --- |
| Q01 | Nakit ödemeler | term |
| Q02 | 200–500 TL tutar aralığı | range |
| Q03 | Türk Kahvesi ürün adı | match |
| Q04 | Başarılı, kartlı, 150 TL üzeri ve tatlı dışı | bool |
| Q05 | Ortalama başarılı ödeme | avg |
| Q06 | Toplam ciro | sum |
| Q07 | Kategori bazında adet ve ciro | terms + alt aggregation |
| Q08 | Başarılı ödeme yöntemleri | terms |
| Q09 | Dakikalık ciro | date_histogram + sum |
| Q10 | Başarılı ödeme tutarı istatistikleri | stats |
| Q11 | Son düzeltilen kayıtlar | term + sort |
| Q12 | İşlem durumlarının dağılımı | terms |

Başarısız ve iptal girişimlerinin tutarı işlem değeri olarak korunur; bu kayıtlar
ciroya ve satılan ürün adedine dahil edilmez. Birim ve tüm tutarlar TL cinsindedir.

## Kibana

`python -m yardimci.kibana.setup_kibana`, iki Data View ve kayıtlı bir Discover görünümü
oluşturur. Zaman alanı `timestamp`'tir. Discover üzerinden ham/düzeltilmiş alanlar,
kalite durumu ve reddetme nedenleri incelenir.

Canlı dashboard'da geçerli işlem sayısı, başarılı ciro, ortalama başarılı ödeme,
dakikalık ciro, en çok satılan ürünler, ödeme yöntemleri, işlem durumları ve veri
kalitesi olmak üzere 8 panel bulunur. Son 15 dakika 5 saniyede bir yenilenir.
Grafikler Vega ile Elasticsearch'ten sorgulanır, dashboard zaman ve KQL filtrelerine
uyar. Reddedilen kayıtlar geçerli işlem sayısının ve kalite grafiğinin dışındadır.

![Dashboard](screenshots/dashboard.png)

![Canlı yenileme sonrası dashboard](screenshots/dashboard-live.png)

![Discover](screenshots/discover.png)

## Doğrulama ve teslim kanıtları

- Birim testleri: üretici tutarları, yarım kuruş yuvarlama, hata düzeltme, reddetme,
  geçersiz JSON, offset sırası, yazım hatasında commit etmeme ve mükerrer yazım.
- `python -m yardimci.scripts.verify_pipeline`: gerçek Kafka ve Elasticsearch üzerinde
  9 kontrollü senaryo; 3 CLEAN, 4 REPAIRED, 2 reddedilen kayıt ve idempotent yeniden yazım.
- Ham ve indekslenmiş örnekler: `yardimci/docs/validation-examples.json`.
- 12 sorgunun gerçek sonuçları: `yardimci/docs/query-results.json`.
- Kibana tarafından üretilen dışa aktarım: `yardimci/kibana/saved-objects.ndjson`.
- Producer ve consumer birlikte çalışırken alınmış ekran görüntüleri: `yardimci/docs/screenshots/`.
- Tarayıcı doğrulaması: `yardimci/docs/browser-verification.json`; 8 panelin çizilmesi,
  otomatik yenileme sırasında belge sayısının artması ve ekranın değişmesi kontrol edilir.

Tekrarlanabilir kurulum ve demo komutları kök README'dedir. Tek komutla canlı akış:
`python -m yardimci.scripts.run_demo`. Süreç çıktıları `logs/` altında tutulur.

## Büyük veri kümesi

`yardimci.scripts.load_history`, 100.000 geçmiş ödeme girişimini son tamamlanmış 30 güne
dağıtarak gerçek Kafka → Consumer → Elasticsearch hattından yükler. Sabah kahve,
öğleden sonra tatlı ve yoğun saat/hafta sonu ağırlıkları simülasyona eklenmiştir.
%12 hata oranında tamamlanan yüklemede 88.041 CLEAN, 7.955 REPAIRED ve 4.004
REJECTED kayıt oluşmuştur. Yüklemenin 100.000 Kafka onayı, consumer commit'i ve
Elasticsearch belge kimliği ayrı ayrı doğrulanmıştır. Rapor `yardimci/docs/historical-load.json` içindedir.

Canlı consumer her kaydı `index()` ile yazar, yazım başarılı olunca offset'i
ilerletir. Geçmiş yüklemede açıkça seçilen toplu işleme, batch'in tamamı başarılı
olduktan sonra offset'leri ilerletir. Uzun dönem dashboard'u 30 günü saatlik ciroyla; canlı dashboard son
15 dakikayı dakikalık ciroyla gösterir. Q09 son 15 dakikayla sınırlandırılmıştır.
Tarihler geriye alınmış simülasyon verileridir, gerçek tarihsel satış kaydı değildir.
Kayıtlar Docker volume'larında saklanır; Git deposunda yükleme raporu ve üretim kodu vardır.

![30 günlük geçmiş ödeme analizi](screenshots/history-dashboard.png)

## Kapsam ve sınırlamalar

Bu çalışma yerel eğitim ortamıdır: servisler localhost'a bağlıdır, kimlik doğrulama
kapalıdır, Kafka tek broker ve replication factor 1 kullanır. Gerçek ödeme alınmaz.
Kalıcı veriler Docker volume'larında saklanır. Tam sepet, müşteri yönetimi, banka
entegrasyonu ve üretim ortamına dağıtım bu çalışmanın kapsamında değildir.

Kaynaklar: [Kafka Docker örnekleri](https://github.com/apache/kafka/tree/3.9.2/docker/examples),
[Elasticsearch Query DSL](https://www.elastic.co/guide/en/elasticsearch/reference/8.19/query-dsl.html),
[Aggregations](https://www.elastic.co/guide/en/elasticsearch/reference/8.19/search-aggregations.html),
[Kibana Vega](https://www.elastic.co/guide/en/kibana/8.19/vega.html).
