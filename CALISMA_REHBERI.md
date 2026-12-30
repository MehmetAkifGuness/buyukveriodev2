# Kafe Büyük Veri Projesi — Soru, Cevap ve Kod Konumu Çalışma Rehberi

Bu dosya doğrudan proje kökündedir. **136 soru ve cevap**, ilgili dosyalar ve fonksiyon/satır bağlantıları içerir. Cevaplar mevcut uygulamaya göre yazılmıştır; ileride eklenebilecek özellikler bugün varmış gibi anlatılmaz.

## Nasıl çalışmalıyım?

1. Önce ★ işaretli kritik soruları çalış: veri yolculuğu, consumer doğrulaması, index → commit, tekrar işleme, ciro ve canlı gösterim. Geçmiş yüklemede bulk → commit kullanılır.
2. Cevabı kendi cümlelerinle söyle, ardından **Nerede gösteririm?** bağlantısındaki dosyayı aç.
3. Bir fonksiyonda **girdi → işlem → çıktı/yan etki → hata davranışı** sırasını açıklamayı dene.
4. Notebook'u açıp 13. bölümdeki provayı uygula. Çalışma sırasında yeni veri üreten hücrelerle yalnız belge okuyan hücreleri ayırt et.

Satır bağlantıları GitHub'da `#L` ile açılır. Yerel editör bağlantıyı satıra taşımıyorsa dosyayı açıp yanında yazan satıra git veya fonksiyon adını ara. Notebook için bölüm başlıkları üzerinden ilerle.

## İçindekiler

- 1. Ödevin amacı ve büyük resim
- 2. Dosyalar, fonksiyonlar ve Python yapısı
- 3. Producer ve ödeme üretimi
- 4. Kafka kavramları ve bu projedeki karşılıkları
- 5. Veri doğrulama, düzeltme ve reddetme
- 6. Bulk indeksleme, offset ve hata güvenliği
- 7. Elasticsearch veri modeli ve indeksleme
- 8. On iki Query DSL sorgusunun savunması
- 9. Kibana, Discover ve dashboard
- 10. Geçmiş veri, hızlandırma ve ölçüm
- 11. Testler, çalıştırma ve sunum sırasında müdahale
- 12. Zorlayıcı takip soruları ve sınırları dürüst anlatma
- 13. Sunum provası: adım adım gösterim
- 14. Teknik doğrulama kaynakları

## Ödev şartı → gösterilecek kanıt

| Gereksinim | Bu projedeki kanıt |
| --- | --- |
| Sürekli producer → Kafka | [producer.py](producer.py) |
| Consumer ile kontrol ve düzeltme | [consumer.py](consumer.py) |
| Elasticsearch indeksleme ve yazımdan sonra commit | [consumer.py](consumer.py) |
| En az 10 Query DSL sorgusu | [yardimci/es/queries.json](yardimci/es/queries.json) |
| Çalıştırılmış sorgu sonuçları | [yardimci/docs/query-results.json](yardimci/docs/query-results.json) |
| Data View / Discover / Dashboard kurulumu | [yardimci/kibana/setup_kibana.py](yardimci/kibana/setup_kibana.py) |
| Canlı producer ve consumer çalıştırma | [yardimci/scripts/run_demo.py](yardimci/scripts/run_demo.py) |
| 100.000 geçmiş olayın doğrulaması | [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json) |
| Sunum / uygulamalı anlatım | [kafe_sunumu.ipynb](kafe_sunumu.ipynb) |

## 1. Ödevin amacı ve büyük resim

### S001. Projeyi bir dakikada anlatır mısın? ★

**Cevap:** Kafe ödeme girişimlerini simüle ediyoruz. Producer olayları Kafka’ya gönderiyor; consumer alanları kontrol ediyor, güvenle düzeltilebilenleri onarıyor ve Elasticsearch’e yazıyor. Düzeltilemeyenler ayrı indekste tutuluyor. Query DSL sorgularıyla analiz yapıyor, Kibana’da canlı gösteriyoruz. Ayrıca son tamamlanmış 30 güne dağıtılmış 100.000 geçmiş olay yükledik.

**Nerede gösteririm?** [README.md](README.md); [kafe_sunumu.ipynb](kafe_sunumu.ipynb).

### S002. Ödevin her maddesini nerede karşıladınız? ★

**Cevap:** Sürekli üretim producer’da; kontrol/düzeltme consumer doğrulamasında; canlı indeksleme index() yazımında, geçmiş yükleme bulk yazımında; en az 10 sorgu şartı 12 Query DSL sorgusunda karşılanıyor. Kibana kurulum kodu Data View, Discover görünümü ve dashboard oluşturuyor. Notebook bu adımları çalıştırıp anlatıyor.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109; [consumer.py → consume_batch](consumer.py#L153) — satır 153; [yardimci/es/queries.json](yardimci/es/queries.json); [yardimci/kibana/setup_kibana.py → main](yardimci/kibana/setup_kibana.py#L26) — satır 26.

### S003. Veriler gerçek bir kafeden mi geliyor?

**Cevap:** Hayır, ürünleri ve fiyatları örnek bir menüden seçen simülasyon kullanıyoruz. Gerçek müşteri, banka veya kart bilgisi işlemiyoruz. Ödev rastgele üretilen veriye izin veriyor. Geçmiş veri üretimi de gerçek geçmiş satışlardan değil, geriye atanmış simülasyon zamanlarından oluşuyor.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29; [yardimci/scripts/historical_payments.py → generate_history](yardimci/scripts/historical_payments.py#L14) — satır 14.

### S004. Bir kayıt neyi temsil ediyor?

**Cevap:** Tek ürün çeşidi ve o üründen belirli adet içeren bir ödeme girişimini temsil ediyor. Örneğin iki latte tek kayıttır. Çok ürünlü sepet, sipariş satırları ve gerçek banka provizyonu bu veri modelinde yok.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29; [README.md](README.md).

### S005. Neden doğrudan Elasticsearch yerine Kafka kullandınız?

**Cevap:** Ödev gereksinimini karşılamanın yanında, üretim ile işlemeyi ayırmak için. Consumer durmuşken Kafka’daki mesajlar saklama süresi ve disk kapasitesi elverdiği ölçüde birikebilir; consumer daha sonra işleyebilir. Farklı consumer grupları aynı olay akışını bağımsız kullanabilir.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109; [consumer.py → run](consumer.py#L180) — satır 180; [docker-compose.yml](docker-compose.yml).

### S006. Sistemde hangi parçalar sürekli, hangileri tek seferlik çalışıyor?

**Cevap:** Canlı producer ve consumer sürekli çalışabilir. Kafka, Elasticsearch ve Kibana servisleri ayakta kalır. Geçmiş yükleyici belirli sayıda kayıt yükleyip çıkar; kafka-init topic oluşturup çıkar; Kibana kurulum betiği nesneleri hazırlayıp çıkar. Notebook mevcut sürekli akışı izler; bir kontrollü mesaj gönderir, akışı başlatıp durdurmaz. Sunum öncesi ayrı terminalde python -m yardimci.scripts.run_demo açılır ve gösterim bitene kadar açık kalır.

**Nerede gösteririm?** [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16; [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88; [docker-compose.yml](docker-compose.yml); [kafe_sunumu.ipynb](kafe_sunumu.ipynb).

### S007. Spark kullandınız mı, neden?

**Cevap:** Spark kullanmadık; ödevde zorunlu değildi. Gerekli alan doğrulama, düzeltme ve indeksleme işlemlerini Python consumer ile gerçekleştirdik. Bu sürümde dağıtık join, karmaşık zaman pencereleri veya Spark gerektiren dönüşümler bulunmuyor.

**Nerede gösteririm?** [requirements.txt](requirements.txt); [consumer.py → run](consumer.py#L180) — satır 180.

### S008. 100.000 kayıt tek başına gerçek büyük veri ölçeği olduğunu kanıtlar mı? ★

**Cevap:** Hayır. Bu bir ders demosu ve ölçülebilir veri hacmi. Çalışmada sürekli veri akışı, mesajların ayrıştırılması, hata yönetimi, toplu işleme ve analiz hattını uyguluyoruz. Tek makinedeki bu sonuçla sınırsız ölçek veya kurumsal kapasite iddiasında bulunmuyoruz.

**Nerede gösteririm?** [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json); [yardimci/docs/final-report.md](yardimci/docs/final-report.md).

## 2. Dosyalar, fonksiyonlar ve Python yapısı

### S009. Projenin ana dosyaları ve sorumlulukları neler? ★

**Cevap:** `producer.py` ödeme üretimini, kontrollü hataları ve Kafka gönderimini; `consumer.py` doğrulama/düzeltme, indeksleme ve commit işlemlerini yönetir. `load_history.py` büyük yüklemeyi, `run_demo.py` süreçleri, `run_queries.py` analiz sorgularını, `setup_kibana.py` görselleştirme kurulumunu yönetir.

**Nerede gösteririm?** [README.md](README.md).

### S010. Kendi yazdığınız temel sınıf hangisi? ★

**Cevap:** Üretim kodundaki özel sınıf `PaymentValidationError` olup `ValueError` sınıfından türeyen bir istisnadır. Veri üretme ve doğrulama gibi iş akışlarını ağırlıklı olarak fonksiyonlarla düzenledik. Test dosyalarında ayrıca `unittest.TestCase` alt sınıfları var. Projede olmayan PaymentService gibi sınıflar varmış gibi anlatmamalıyım.

**Nerede gösteririm?** [consumer.py → PaymentValidationError](consumer.py#L19) — satır 19; [yardimci/tests/test_history.py → HistoryTests](yardimci/tests/test_history.py#L14) — satır 14.

### S011. KafkaProducer, KafkaConsumer ve Elasticsearch sizin sınıflarınız mı?

**Cevap:** Hayır. Bunlar bağımlılıklardan içe aktardığımız istemci sınıfları. Bu sınıflardan oluşturduğumuz `producer`, `consumer` ve `client` nesneleriyle dış sistemlere bağlanıyoruz. İş kurallarını ise bizim fonksiyonlarımız uyguluyor.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109; [consumer.py → run](consumer.py#L180) — satır 180.

### S012. Neden her şey sınıf değil?

**Cevap:** Bu kapsamda çoğu iş girdiyi alıp sonuç döndüren küçük dönüşümlerden oluşuyor. Modüller sorumlulukları ayırıyor; fonksiyonlar doğrudan test edilebiliyor. Bir sorumluluğun durumunu ve yaşam döngüsünü sınıfta toplamak gerektiğinde sınıf tercih edilebilir; bu projede sırf sınıf sayısını artırmak için sarmalayıcı eklemedik.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [producer.py → generate_payment](producer.py#L29) — satır 29.

### S013. Fonksiyon, sınıf ve nesne farkını projenizden açıklar mısın?

**Cevap:** `generate_payment` çağrılabilen bir fonksiyondur. `KafkaProducer` nesne oluşturmak için kullanılan bir sınıftır. `producer = KafkaProducer(...)` satırından sonra `producer` o sınıfın bir örneğidir. `producer.send(...)` örneğin metodunu çağırır.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29; [producer.py → run](producer.py#L109) — satır 109.

### S014. Bir ödeme Python’da hangi veri yapısında tutuluyor?

**Cevap:** Alan adlarını değerlerle eşleyen bir `dict` içinde. Ürün menüsü tuple’lardan oluşur. Batch’ler listelerde, sayaçlar bazı yerlerde `Counter` içinde tutulur. Kafka’ya gönderirken sözlüğü JSON metnine ve ardından byte dizisine dönüştürüyoruz.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29; [producer.py → run](producer.py#L109) — satır 109; [yardimci/scripts/load_history.py → publish](yardimci/scripts/load_history.py#L28) — satır 28.

### S015. Type hint yazınca yanlış tür otomatik engellenir mi?

**Cevap:** Hayır. Örneğin `dict[str, str | int | float]` dönüş açıklaması kodu anlamayı ve statik kontrolü destekler; çalışma anında alan kurallarını otomatik uygulamaz. Gerçek tür ve aralık kontrolleri `normalize_payment`, `number` ve `money` içindedir.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29; [consumer.py → number](consumer.py#L23) — satır 23.

### S016. İş kuralları ile dış sistem kodunu nasıl ayırdınız? ★

**Cevap:** `consumer.py` içindeki `normalize_payment` servis bağlantısı açmayan doğrulama fonksiyonudur. Aynı dosyadaki `prepare_record`, `consume_batch` ve `run` dış sistem akışını yönetir. Sorumluluklar ayrı fonksiyonlarda tutulur; temel işleyişi öğrenmek için başka bir uygulama modülü açmak gerekmez.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S017. raise, except ve finally ne işe yarıyor?

**Cevap:** `raise` hata durumunu çağırana bildirir. `except` beklenen hatayı yakalayıp reddedilen kayıt oluşturma veya anlaşılır çıkış yapma gibi davranışları seçer. `finally` başarılı veya hatalı bitişte istemcilerin ve süreçlerin kapatılmasını sağlar.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [consumer.py → prepare_record](consumer.py#L129) — satır 129; [consumer.py → run](consumer.py#L180) — satır 180.

### S018. Neden özel PaymentValidationError kullanıyorsunuz?

**Cevap:** İş kuralı ihlalini açıkça adlandırmak için. Böylece geçersiz ödeme ile Elasticsearch bağlantı sorunu aynı işlem gibi ele alınmıyor: geçersiz ödeme reddedilen indekse yazılır; altyapı hatası başarılı işlem kabul edilmez ve offset ilerletilmez.

**Nerede gösteririm?** [consumer.py → PaymentValidationError](consumer.py#L19) — satır 19; [consumer.py → prepare_record](consumer.py#L129) — satır 129; [consumer.py → main](consumer.py#L223) — satır 223.

### S019. if __name__ == "__main__" ne yapıyor?

**Cevap:** Dosya giriş noktası olarak çalıştırıldığında `main()` çağrılır. Modül başka bir dosyadan içe aktarıldığında bu blok çalışmaz. Notebook’un `run_demo.main` fonksiyonunu içe aktarabilmesi de bu ayrım sayesinde mümkündür.

**Nerede gösteririm?** [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16; [producer.py → main](producer.py#L140) — satır 140; [kafe_sunumu.ipynb](kafe_sunumu.ipynb).

### S020. Producer ve consumer nasıl çalıştırılıyor?

**Cevap:** Ana girişler kökteki `producer.py` ve `consumer.py` dosyalarıdır. Proje kökünden `python producer.py` veya `python consumer.py` çalıştırılır. Yardımcı araçlar bu kök modüllerdeki fonksiyonları doğrudan içe aktarır; consumer için paket içi göreli import gerekmiyor.

**Nerede gösteririm?** [consumer.py](consumer.py); [producer.py](producer.py); [README.md](README.md).

### S021. argparse ve komut satırı seçenekleri neden var?

**Cevap:** Topic, grup, kayıt sayısı, batch boyutu ve hata oranı gibi ayarları kaynak kodu değiştirmeden seçebilmek için. Sınır kontrolleri hatalı değerle başlamayı engeller. Demo `main(argv=None)` biçiminde olduğundan notebook aynı giriş noktasına açık bir argüman listesi de verebilir.

**Nerede gösteririm?** [consumer.py → main](consumer.py#L223) — satır 223; [producer.py → main](producer.py#L140) — satır 140; [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16.

## 3. Producer ve ödeme üretimi

### S022. generate_payment adım adım ne yapıyor? ★

**Cevap:** Ürünü ve kuruş cinsinden fiyatını seçer; 1–4 adet ve örnek indirim yüzdesi belirler. Ara toplamı, indirim tutarını ve toplamı hesaplar. UUID işlem kimliği, zaman, kasa, yöntem ve durumla birlikte sözlük döndürür. Geçmiş üretimde ürün, zaman ve rastgelelik kaynağı dışarıdan verilebilir.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29.

### S023. Ödeme tutarı nasıl hesaplanıyor?

**Cevap:** `ara_toplam = birim_fiyat_kuruş × adet`; `indirim = (ara_toplam × indirim_yüzdesi + 50) // 100`; `toplam = ara_toplam − indirim`. Sonuçlar JSON’da TL olarak yazılır. +50, yüzde hesaplamasında yarım kuruşu yukarı yuvarlamak içindir.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29; [yardimci/tests/test_payment_generator.py → test_half_kurus_discount_rounds_up](yardimci/tests/test_payment_generator.py#L40) — satır 40.

### S024. Neden hesap sırasında float yerine kuruş kullanıyorsunuz?

**Cevap:** İkili kayan nokta gösteriminin para hesabında oluşturabileceği belirsizlikleri azaltmak için üretimde tam sayı kuruş, doğrulamada Decimal ve ardından tam sayı kuruş kullanıyoruz. JSON’a TL cinsinden sayı yazıyoruz; uygulamadaki bütün olası finans problemlerini çözmüş olduğumuz iddiasında bulunmuyoruz.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29; [consumer.py → money](consumer.py#L35) — satır 35.

### S025. JSON, Python sözlüğü ve UTF-8 aynı şey mi?

**Cevap:** Hayır. Python sözlüğü çalışma anındaki veri yapısıdır. JSON veri alışverişi için metin biçimidir. UTF-8 metni byte dizisine dönüştüren kodlamadır. Producer sözlük → JSON → UTF-8 bytes yolunu, consumer ise JSON çözümleme ve doğrulama yolunu kullanır.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109; [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S026. ensure_ascii=False ve allow_nan=False ne sağlıyor?

**Cevap:** `ensure_ascii=False` Türkçe karakterlerin JSON metninde okunabilir kalmasını sağlar; gönderilen metin UTF-8’e çevrilir. `allow_nan=False`, NaN/Infinity gibi standart JSON sayı biçimine uymayan değerleri üretici tarafında sessizce yazmayı engeller. Consumer sayısal alanlarda ayrıca sonluluk kontrolü yapar.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109; [consumer.py → number](consumer.py#L23) — satır 23.

### S027. Mesajın key ve value alanları neler? ★

**Cevap:** Key, UTF-8 byte biçimindeki `payment_id`; value ise ödemenin JSON byte içeriğidir. Key partition seçiminde kullanılabilir. Her ödeme yeni UUID taşıdığı için bütün ürünleri veya aynı kasayı tek partition’da sıralama hedeflemiyoruz.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109.

### S028. Canlı producer gönderimin başarılı olduğunu nasıl anlıyor?

**Cevap:** `send(...).get(timeout=15)` ile gönderim sonucunu bekliyor. Başarı onayı gelmeden kaydı ekrana gönderilmiş gibi yazmıyor. Hata yükselirse program hata çıkışı yapıyor. Bu onay consumer’ın mesajı işlediği veya Kibana’nın grafiği yenilediği anlamına gelmez.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109; [producer.py → main](producer.py#L140) — satır 140.

### S029. Saniyede kaç kayıt gönderiyorsunuz?

**Cevap:** Canlı producer ve yardimci.scripts.run_demo varsayılan olarak 0,5 saniyelik aralık ve %10 hata oranı kullanır; yaklaşık 2 kayıt/s hedeflenir. Notebook mevcut akışı gözler. Gönderim onayı için geçen süre de eklendiğinden bu değerler kesin hız garantisi değildir.

**Nerede gösteririm?** [producer.py → main](producer.py#L140) — satır 140; [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16; [kafe_sunumu.ipynb](kafe_sunumu.ipynb).

### S030. Sürekli çalışma nasıl sonlandırılıyor?

**Cevap:** Producer’da `--count 0` sürekli döngü; pozitif count belirli sayıda gönderim demektir. Demo `--duration 0` ile sürekli, pozitif duration ile süreli çalışır. Ctrl+C/Interrupt işlenir, finally blokları istemci veya alt süreçleri kapatır. Demo alt süreçleri sonlandırabildiği için bekleyen kayıtlar consumer yeniden başlatıldığında tekrar işlenebilir.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109; [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16.

### S031. Hataları rastgele nasıl ekliyorsunuz?

**Cevap:** Belirlenen hata olasılığına göre altı moddan biri seçilir: eksik toplam, yanlış toplam, sayısal metinler, ödeme yöntemi yazımı, negatif adet veya eksik timestamp. `inject_fault` önce sözlüğün kopyasını alır; özgün kaydı yerinde değiştirmez. Hatalı kayıtların hepsinin reddedilmesini beklemiyoruz; bir kısmı onarılabilir.

**Nerede gösteririm?** [producer.py → inject_fault](producer.py#L66) — satır 66; [producer.py → run](producer.py#L109) — satır 109.

## 4. Kafka kavramları ve bu projedeki karşılıkları

### S032. Topic, broker, partition ve offset nedir? ★

**Cevap:** Broker Kafka sunucusudur; topic mantıksal olay kanalıdır; partition topic’in sıralı bölümüdür; offset mesajın o partition içindeki konumudur. Bizim canlı topic’imiz `cafe.payments`; broker Docker’da çalışır ve topic üç partition ile oluşturulur.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml); [consumer.py → consume_batch](consumer.py#L153) — satır 153.

### S033. Neden üç partition seçtiniz?

**Cevap:** Mesajları bölümlere dağıtmayı ve consumer group üzerinden paralel işlemeyi göstermek için. Bu değer ölçümle bulunmuş optimum kapasite değildir. Aynı grup içinde üç partition’ın tüketim işini en fazla üç consumer paylaşabilir; fazla consumer bu topic açısından boşta kalabilir.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml); [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88.

### S034. Partition sayısı ile replication factor aynı şey mi? ★

**Cevap:** Hayır. Partition verinin bölümlere ayrılmasıdır; replication factor her partition’ın kopya sayısıdır. Bizde üç partition, replication factor 1 var. Üç partition olması üç broker veya üç yedek kopya olduğu anlamına gelmez.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml); [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88.

### S035. Mesajların sırası garanti ediliyor mu?

**Cevap:** Kafka sıralamayı partition içinde sağlar; farklı partition’lar için tek bir genel sıra varsayamayız. Consumer batch’inde farklı partition kayıtları bulunabilir. Geçmiş generator da olayları tarih sırasıyla üretmek zorunda değildir; grafiklerde olay zamanı kullanılır.

**Nerede gösteririm?** [consumer.py → run](consumer.py#L180) — satır 180; [yardimci/scripts/historical_payments.py → generate_history](yardimci/scripts/historical_payments.py#L14) — satır 14.

### S036. Consumer group ne işe yarıyor?

**Cevap:** Aynı grup kimliğine sahip consumer’lar partition işini paylaşır ve grubun commit edilmiş ilerlemesini kullanır. Farklı grup aynı veriyi kendi ilerlemesiyle bağımsız okuyabilir. Canlı grubun varsayılanı `cafe-es-indexer-v1`; tarihsel yükleme ve doğrulama farklı gruplar oluşturur.

**Nerede gösteririm?** [consumer.py → main](consumer.py#L223) — satır 223; [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88; [yardimci/scripts/verify_pipeline.py → main](yardimci/scripts/verify_pipeline.py#L23) — satır 23.

### S037. İki consumer aynı gruptaysa her ikisi de bütün kayıtları alır mı?

**Cevap:** Aynı topic’in aynı partition’ını aynı anda normal grup atamasında tek consumer işler; grup üyeleri işi paylaşır. Her consumer’ın bütün olayları bağımsız görmesini istiyorsak farklı gruplar gerekir. Farklı gruplar aynı Elasticsearch kimliklerine yazarsa yazımlar tekrarlanabilir.

**Nerede gösteririm?** [consumer.py → run](consumer.py#L180) — satır 180; [yardimci/scripts/verify_pipeline.py → main](yardimci/scripts/verify_pipeline.py#L23) — satır 23.

### S038. Commit neyi kaydediyor? ★

**Cevap:** Consumer grubunun ilgili topic/partition için nereden devam edeceğini kaydediyor. Biz işlenen son mesajın offset’ini değil, bir sonrakini commit ediyoruz. Örneğin offset 7 işlendiyse devam konumu 8 olur. Bu, Elasticsearch’te belge kaydetme işlemiyle aynı işlem değildir.

**Nerede gösteririm?** [consumer.py → consume_batch](consumer.py#L153) — satır 153; [yardimci/tests/test_payment_consumer.py → test_commit_happens_after_successful_write](yardimci/tests/test_payment_consumer.py#L54) — satır 54.

### S039. auto_offset_reset="earliest" her açılışta bütün mesajları tekrar okur mu? ★

**Cevap:** Hayır. Geçerli commit edilmiş offset varsa oradan devam edilir. earliest, kullanılabilir commit konumu olmadığında başlangıç konumu seçimine etki eder; o anda saklanmış en erken veriden başlatır. Farklı ve yeni grup kimliği kullanmak yeniden okumaya yol açabilir.

**Nerede gösteririm?** [consumer.py → run](consumer.py#L180) — satır 180; [yardimci/scripts/verify_pipeline.py → main](yardimci/scripts/verify_pipeline.py#L23) — satır 23.

### S040. Neden enable_auto_commit=False?

**Cevap:** İşlenmemiş veya Elasticsearch’e yazılamamış bir mesajın tamamlanmış sayılmasını engellemek için. Canlı akışta index() başarılı olduktan sonra; geçmiş yüklemede bulk işleminin tamamı başarılı olduktan sonra açıkça commit ediyoruz. İstemci kapanırken de `autocommit=False` kullanıyoruz.

**Nerede gösteririm?** [consumer.py → run](consumer.py#L180) — satır 180; [consumer.py → consume_batch](consumer.py#L153) — satır 153.

### S041. acks="all" ve enable_idempotence=True ne sağlıyor? ★

**Cevap:** acks=all, Kafka’nın o anki in-sync replica kümesinden gereken onayı bekletir; üretici idempotence özelliği Kafka’ya gönderim tekrarlarında mükerrer yazımı önlemeyi destekler. Bizde replication factor 1 olduğu için acks=all çok makineli yedeklilik sağlamaz. Ayrıca bunlar consumer’ın Elasticsearch’e tam bir kez yazdığını garanti etmez. Kafka kavramları için belgenin sonundaki resmî kaynaklara bakılabilir.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109; [yardimci/scripts/load_history.py → publish](yardimci/scripts/load_history.py#L28) — satır 28; [docker-compose.yml](docker-compose.yml).

### S042. ZooKeeper kullanıyor musunuz, KRaft ne?

**Cevap:** Bu kurulum KRaft modunda; Kafka metadata yönetimi için ayrıca ZooKeeper servisi çalıştırmıyoruz. Tek Kafka düğümünde broker ve controller rolleri birlikte yapılandırılmış. Bu tek düğümlü ders kurulumu yüksek erişilebilir bir küme değildir.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml).

### S043. Consumer kapalıyken producer çalışırsa ne olur?

**Cevap:** Kafka çalışıyorsa mesajlar topic’te birikebilir. Consumer yeniden başladığında commit konumundan devam ederek geride kalanları işler. Bunu sınırsız saklama olarak anlatmam: retention, broker diski ve hata durumları önemlidir; uygulama her duruma karşı sınırsız veri kaybı garantisi vermez.

**Nerede gösteririm?** [producer.py → run](producer.py#L109) — satır 109; [consumer.py → run](consumer.py#L180) — satır 180; [docker-compose.yml](docker-compose.yml).

### S044. Docker içindeki ve Windows üzerindeki Kafka adresleri neden farklı?

**Cevap:** Docker ağındaki servisler iç listener olan `kafka:29092` adresini kullanır. Windows’ta çalışan Python istemcileri `127.0.0.1:9092` kullanır. Advertised listener, broker’ın istemciye hangi adresi bildireceğini belirler. Bu projede IPv6 localhost uyuşmazlığını önlemek için dış adres açıkça IPv4 yapılmıştır.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml); [consumer.py → main](consumer.py#L223) — satır 223.

### S045. Geçmiş topic’indeki mesajlar neden canlı topic’inde değil?

**Cevap:** 100.000 kaydı canlı topic’in mevcut offset ve backlog durumundan bağımsız yüklemek için her çalıştırmada `cafe.history.<run_id>` oluşturuyoruz. Ayrı consumer grubu yalnız bu yüklemeyi işler; sonuçlar aynı iki Elasticsearch indeksine gider. Canlı topic’in adı değişmez.

**Nerede gösteririm?** [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88; [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json).

## 5. Veri doğrulama, düzeltme ve reddetme

### S046. Consumer’da bir mesaj ilk olarak hangi fonksiyona gidiyor? ★

**Cevap:** Varsayılan run, KafkaConsumer üzerinde tek tek kayıt okuyup consume_record çağırır. Geçmiş yüklemede --batch-size 500 verilirse poll ve consume_batch yolu kullanılır. Orada her kayıt `prepare_record` ile JSON’a çözülür ve `normalize_payment` içine gider. Böylece Kafka kaydı, doğrulanmış ödeme veya reddetme belgesine dönüştürülür.

**Nerede gösteririm?** [consumer.py → run](consumer.py#L180) — satır 180; [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S047. normalize_payment ne alıyor, ne döndürüyor? ★

**Cevap:** JSON çözümlemesinden gelen Python nesnesini alır; bunun sözlük olmasını bekler. Alanları kontrol edip standartlaştırılmış ödeme sözlüğü döndürür. Sonuca kalite durumu ve değişen alanları ekler. Güvenle işlenemeyen durumda `PaymentValidationError` yükseltir; kendisi veri tabanına yazmaz.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42.

### S048. Eksik veya yanlış toplamı nasıl düzeltiyorsunuz? ★

**Cevap:** Toplam türetilmiş alandır. Geçerli adet, fiyat ve indirimden tekrar hesaplarız. Örneğin 2 × 100 TL − 10 TL = 190 TL. Gelen toplam eksik ya da farklıysa yeni toplam yazılır ve `repairs` listesine `total_amount` eklenir. Toplamın kendisi bozuk olsa da temel girdiler geçerliyse onarım yapılabilir.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [producer.py → inject_fault](producer.py#L66) — satır 66.

### S049. Fiyat veya indirim eksikse de tahmin ediyor musunuz?

**Cevap:** Hayır. Eksik fiyatı menüden otomatik tamamlamıyoruz; işlem anındaki gerçek fiyatı bilemeyiz. Eksik indirimi de kendiliğinden sıfır varsaymıyoruz. Bu alanlar doğrulamadan geçemezse kayıt reddedilir.

**Nerede gösteririm?** [consumer.py → money](consumer.py#L35) — satır 35; [consumer.py → normalize_payment](consumer.py#L42) — satır 42.

### S050. Sayı metin gelirse ne oluyor?

**Cevap:** Örneğin `"2"` adede, `"100,50"` tutara dönüştürülebilir. Decimal üzerinden sonluluk ve sınırlar kontrol edilir. Bu basit dönüşüm binlik ayırıcıları olan bütün yerel sayı biçimlerini desteklemez; örneğin `1.000,50` genel amaçlı bir yerel sayı ayrıştırıcısıyla çözülmüyor.

**Nerede gösteririm?** [consumer.py → number](consumer.py#L23) — satır 23; [consumer.py → money](consumer.py#L35) — satır 35.

### S051. Negatif, kesirli veya çok büyük adet gelirse ne olur?

**Cevap:** Adet 1–1000 arasında tam sayı olmalı. Negatif, sıfır, kesirli veya sınırı aşan adet reddedilir. Üretici 1–4 üretse de consumer dışarıdan gelebilecek mesajlar için daha geniş ama sınırlı bir kural uygular.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [yardimci/tests/test_payment_validation.py → test_invalid_authoritative_fields_are_rejected](yardimci/tests/test_payment_validation.py#L35) — satır 35.

### S052. True neden adet olarak kabul edilmiyor?

**Cevap:** Python’da bool türü int ile ilişkili olduğundan yalnızca sayısal tür kontrolü yapmak yeterli olmaz. `number` bool değerleri özellikle reddeder. Türetilmiş toplam bool geldiyse ise güvenilir temel alanlardan yeniden hesaplanabilir ve onarım olarak işaretlenir.

**Nerede gösteririm?** [consumer.py → number](consumer.py#L23) — satır 23; [yardimci/tests/test_payment_validation.py → test_boolean_derived_total_is_repaired_even_when_zero](yardimci/tests/test_payment_validation.py#L70) — satır 70.

### S053. NaN, Infinity ve üç ondalıklı para alanlarında ne oluyor?

**Cevap:** Temel sayısal alanlarda sonlu olmayan değerler reddedilir. Para alanları en fazla iki ondalık basamakla ifade edilebilir olmalı; üçüncü basamakta anlamlı değer varsa sessizce yuvarlanmaz. Adet ve temel para alanları için bu kurallar geçerlidir; türetilmiş toplam ise yeniden hesaplanır.

**Nerede gösteririm?** [consumer.py → number](consumer.py#L23) — satır 23; [consumer.py → money](consumer.py#L35) — satır 35; [yardimci/tests/test_payment_validation.py → test_invalid_authoritative_fields_are_rejected](yardimci/tests/test_payment_validation.py#L35) — satır 35.

### S054. Ödeme yöntemindeki KART veya NAKİT yazımını nasıl düzeltiyorsunuz?

**Cevap:** Metindeki kenar boşlukları alınır, harf biçimi standartlaştırılır ve tanımlı eşlemeler uygulanır. `kart/card` → `card`, `nakit/cash` → `cash` olur. Bilinmeyen yöntemi otomatik nakit veya kart kabul etmiyoruz.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [producer.py → inject_fault](producer.py#L66) — satır 66.

### S055. Tarih eksikse neden şimdiki zamanı yazmıyorsunuz? ★

**Cevap:** Ödemenin ne zaman gerçekleştiğini bilmeden şimdi gerçekleşmiş gibi göstermek analizleri yanıltır. Geçerli ödeme için saat dilimli işlem zamanı zorunludur ve UTC’ye çevrilir. Reddedilen belgedeki timestamp ise ayrı anlam taşır: consumer’ın reddetme zamanıdır.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S056. CLEAN, REPAIRED ve REJECTED ne demek? ★

**Cevap:** CLEAN: doğrulanan alanlarda değişiklik gerekmedi. REPAIRED: kayıt güvenle standartlaştırıldı veya türetilmiş alan düzeltildi. REJECTED: güvenilir biçimde işlenemedi ve ayrı indekse yazıldı. REJECTED, geçerli ödeme indeksindeki bir quality_status değeri olarak saklanmıyor; ayrı reddetme belgesi oluşturuluyor.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S057. failed ödeme ile REJECTED kayıt aynı mı? ★

**Cevap:** Hayır. `status=failed` işletmedeki ödeme girişiminin başarısız olmasıdır; alanları doğruysa kayıt CLEAN olabilir. REJECTED ise veri doğrulama sorunudur. `successful` bir ödeme iddiası taşıyan mesaj da negatif adet içeriyorsa veri olarak reddedilebilir.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29; [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [yardimci/tests/test_payment_validation.py → test_failed_payment_status_and_value_preserved](yardimci/tests/test_payment_validation.py#L65) — satır 65.

### S058. Toplam tutar sıfırsa her zaman reddedilir mi?

**Cevap:** Hayır. Temel alanlar geçerliyse ve indirim ara toplama eşitse hesaplanan toplam sıfır olabilir. Birim fiyat sıfır olamaz; indirim negatif veya ara toplamdan büyük olamaz. Sıfır toplamı otomatik başarısız ödeme saymıyoruz.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [yardimci/tests/test_payment_validation.py → test_boolean_derived_total_is_repaired_even_when_zero](yardimci/tests/test_payment_validation.py#L70) — satır 70.

### S059. Bozuk JSON, liste veya boş Kafka mesajı gelirse?

**Cevap:** Geçersiz JSON ve UTF-8, sözlük olmayan JSON ya da boş/tombstone mesajı ödeme olarak kabul edilmez. Consumer uygun hata nedeni, ham içeriğin okunabilir gösterimi, topic, partition ve offset ile reddetme belgesi hazırlar. Geçersiz UTF-8 gösteriminde yerine koyma karakterleri kullanılabilir; bu ham baytların kusursuz kopyası değildir.

**Nerede gösteririm?** [consumer.py → prepare_record](consumer.py#L129) — satır 129; [yardimci/tests/test_payment_consumer.py → test_bad_json_invalid_utf8_and_tombstones_are_durably_rejected](yardimci/tests/test_payment_consumer.py#L75) — satır 75.

### S060. repairs ne tutuyor, tüm eski değerleri tutuyor mu?

**Cevap:** Değiştirilen alanların adlarını tutuyor; tam bir eski-yeni değer denetim günlüğü değil. Kontrollü örneklerde ham ve saklanan değerler ayrıca doğrulama raporuna yazılıyor. Kafka’da ham mesajlar saklama politikası çerçevesinde bulunur; geçerli Elasticsearch belgesinde bütün ham mesajın ayrı kopyası yoktur.

**Nerede gösteririm?** [consumer.py → put](consumer.py#L48) — satır 48; [yardimci/docs/validation-examples.json](yardimci/docs/validation-examples.json); [producer.py → run](producer.py#L109) — satır 109.

### S061. Fazladan alan ve geçersiz ürün adı gelirse ne olur?

**Cevap:** Normalizer yalnız tanımlı alanları sonuç sözlüğüne koyar; bilinmeyen alanlar aktarılmaz. Ürün ve kategori için metin kontrolü var, fakat menüde gerçekten var mı veya fiyatı menüyle uyumlu mu diye katalog doğrulaması yapılmıyor. Dolayısıyla bütün ticari doğruluk sorunlarını yakaladığımızı söylememeliyim.

**Nerede gösteririm?** [consumer.py → normalize_payment](consumer.py#L42) — satır 42; [yardimci/tests/test_payment_validation.py → test_timezone_normalized_and_unknown_fields_not_indexed](yardimci/tests/test_payment_validation.py#L58) — satır 58.

## 6. Bulk indeksleme, offset ve hata güvenliği

### S062. prepare_record ne döndürüyor? ★

**Cevap:** Bir Elasticsearch action sözlüğü ile kalite bilgisini döndürüyor. Action içinde `_index`, `_id`, `_source` var. Geçerli kaydın hedefi `cafe-payments`, kimliği payment_id; reddedilenin hedefi `cafe-payments-rejected`, kimliği topic-partition-offset birleşimidir.

**Nerede gösteririm?** [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S063. Üretimde tek kayıt işleyen fonksiyon mu, bulk fonksiyonu mu çalışıyor? ★

**Cevap:** Canlı varsayılan batch-size=1 olup run → consume_record → client.index() → commit yolunu kullanır. Geçmiş yükleyici açıkça --batch-size 500 verir ve toplu consume_batch yolunu kullanır. process_record tek belge yazımı için testlerde de kullanılan yardımcıdır.

**Nerede gösteririm?** [consumer.py → run](consumer.py#L180) — satır 180; [consumer.py → consume_batch](consumer.py#L153) — satır 153; [yardimci/tests/test_payment_consumer.py → test_commit_happens_after_successful_write](yardimci/tests/test_payment_consumer.py#L54) — satır 54.

### S064. consume_batch içindeki kritik sıralama nedir? ★

**Cevap:** Önce tüm kayıtlar action’lara hazırlanır. Sonra bulk ile yazılır. Bulk başarılı dönerse her partition için batch’teki en büyük offset + 1 hesaplanıp commit edilir. Bu sırayı değiştirmek, yazılmayan verinin işlenmiş sayılması riskini doğurur.

**Nerede gösteririm?** [consumer.py → consume_batch](consumer.py#L153) — satır 153.

### S065. Batch içindeki tek bir Elasticsearch yazımı başarısızsa? ★

**Cevap:** `raise_on_error=True` nedeniyle bulk helper hata yükseltir ve commit satırına ulaşılmaz. Bazı belgeler yazılmış olabilir; bütün batch’in geri alındığını söylemiyoruz. Yeniden başlatmada commit edilmeyen kayıtlar tekrar işlenebilir ve sabit kimlikler sayesinde başarılı yazımların tekrarı yeni belge üretmez.

**Nerede gösteririm?** [consumer.py → consume_batch](consumer.py#L153) — satır 153; [yardimci/tests/test_history.py → test_bulk_partial_failure_never_commits](yardimci/tests/test_history.py#L41) — satır 41.

### S066. Geçerli bir kayıtla reddedilen bir kayıt aynı batch’te olabilir mi?

**Cevap:** Evet. Her action kendi hedef indeksini taşır. İki indekse yapılacak bütün gerekli yazımlar başarılı olduktan sonra Kafka offset’leri ilerletilir. Reddedilen kaydın kalıcı kaydı yazılamazsa da batch başarıyla tamamlanmış sayılmaz.

**Nerede gösteririm?** [consumer.py → prepare_record](consumer.py#L129) — satır 129; [consumer.py → consume_batch](consumer.py#L153) — satır 153.

### S067. Batch birden fazla partition içerirse hangi offset commit ediliyor?

**Cevap:** Tek bir genel offset yoktur. TopicPartition anahtarlı bir sözlük oluşturulur. Her partition’da başarıyla yazılan batch kayıtlarının en yüksek offset’inin bir fazlası tutulur. Örneğin partition 1’de son 8, partition 2’de son 12 ise sırasıyla 9 ve 13 commit edilir.

**Nerede gösteririm?** [consumer.py → consume_batch](consumer.py#L153) — satır 153; [yardimci/tests/test_history.py → test_bulk_commits_each_partition_only_after_all_writes](yardimci/tests/test_history.py#L49) — satır 49.

### S068. Batch boyutu tam 500 olana kadar bekliyor musunuz?

**Cevap:** Hayır. Poll en fazla belirlenen sayıda kayıt döndürür; daha az kayıt varsa daha küçük batch işlenebilir. Canlı varsayılan tek tek işlemedir. Geçmiş yüklemede açıkça 500 kayıtlık poll seçilir ve poll bekleme süresi 1000 ms’dir. Elasticsearch helper’ında chunk_size 500’dür; CLI batch boyutu daha büyük seçilirse helper bunu daha küçük HTTP parçalarına bölebilir.

**Nerede gösteririm?** [consumer.py → run](consumer.py#L180) — satır 180; [consumer.py → consume_batch](consumer.py#L153) — satır 153; [consumer.py → main](consumer.py#L223) — satır 223.

### S069. Elasticsearch’e yazıldıktan sonra commit başarısız olursa?

**Cevap:** Belge yazılmış ama Kafka ilerlemesi kaydedilememiş olabilir. Aynı mesaj tekrar işlenebilir. Sabit `_id` ile tekrar yazmak bu normal tekrar durumunda mükerrer belge oluşmasını önler. Başarılı yazım ile commit arasında atomik işlem olmadığı için bu olasılık tasarımın parçasıdır.

**Nerede gösteririm?** [consumer.py → consume_batch](consumer.py#L153) — satır 153; [yardimci/tests/test_payment_consumer.py → test_replay_uses_the_same_document_id](yardimci/tests/test_payment_consumer.py#L83) — satır 83.

### S070. Exactly-once garantiniz var mı? ★

**Cevap:** Kafka ve Elasticsearch arasında atomik exactly-once işlemi kurmadık. Commit sonrası ilerleme, hata halinde yeniden okuma ve idempotent belge kimlikleriyle en az bir kez işleme yaklaşımı kullanıyoruz. Üretici idempotence ayarı, bu iki sistem arasındaki atomiklik eksikliğini tek başına çözmez.

**Nerede gösteririm?** [consumer.py → consume_batch](consumer.py#L153) — satır 153; [yardimci/docs/final-report.md](yardimci/docs/final-report.md).

### S071. Aynı payment_id farklı içerikle tekrar gelirse ne olur?

**Cevap:** Mevcut indeksleme `index` işlemi kullandığı için aynı kimlikli belge yeni içerikle üzerine yazılabilir. İşlem sırası/versiyon denetimi veya iş düzeyinde çakışma çözümü eklemedik. Farklı UUID’lerle gelen mantıksal olarak aynı ödemeyi de bu yöntem otomatik tanımaz.

**Nerede gösteririm?** [consumer.py → prepare_record](consumer.py#L129) — satır 129; [consumer.py → consume_batch](consumer.py#L153) — satır 153.

### S072. max_messages sınırı büyük batch içinde aşılır mı?

**Cevap:** Canlı döngü her kayıttan sonra sınırı kontrol eder. Toplu işleme döngüsü kalan mesaj sayısı ile batch boyutunun küçüğünü poll limitine verir. Böylece örneğin 3 kayıt kaldığında 500 kayıt çekip hepsini commit etmez. Sıfır max_messages sürekli çalışma anlamındadır.

**Nerede gösteririm?** [consumer.py → run](consumer.py#L180) — satır 180; [consumer.py → main](consumer.py#L223) — satır 223.

### S073. Consumer boş poll döndürürse ne oluyor?

**Cevap:** Geçmiş yüklemenin toplu işleme yolunda boş liste `consume_batch` içine gider ve hemen boş sonuç döner. Elasticsearch’e bulk çağrısı ve Kafka commit’i yapılmaz. Canlı döngü ise Kafka iterator'ünde yeni kayıt gelmesini bekler.

**Nerede gösteririm?** [consumer.py → consume_batch](consumer.py#L153) — satır 153; [yardimci/tests/test_history.py → test_empty_batch_does_not_write_or_commit](yardimci/tests/test_history.py#L66) — satır 66.

## 7. Elasticsearch veri modeli ve indeksleme

### S074. Index, document, _id ve mapping nedir?

**Cevap:** Index belgelerin saklandığı yapıdır; document tek JSON kaydıdır; `_id` belgenin kimliğidir; mapping alanların tiplerini ve indeksleme davranışlarını tanımlar. Bizde geçerli ödemeler ve reddedilen kayıtlar için iki ayrı indeks ve iki mapping var.

**Nerede gösteririm?** [yardimci/es/mapping.json](yardimci/es/mapping.json); [yardimci/es/rejected_mapping.json](yardimci/es/rejected_mapping.json); [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S075. Neden dynamic: strict kullandınız?

**Cevap:** Doğrulanmış modelin dışında beklenmeyen bir alanın Elasticsearch tarafından sessizce şemaya eklenmesini engellemek için. Böyle bir alan doğrudan strict indekse yazılırsa hata oluşur. Bizim normalizer zaten sonucu açık alanlarla oluşturduğu için gelen her ek alanın mutlaka strict hatası oluşturacağını söyleyemeyiz.

**Nerede gösteririm?** [yardimci/es/mapping.json](yardimci/es/mapping.json); [consumer.py → normalize_payment](consumer.py#L42) — satır 42.

### S076. text ile keyword neden farklı?

**Cevap:** `text` analiz edilerek sözcük temelli arama için kullanılır; `keyword` tam değer filtreleme ve gruplama için uygundur. `product_name` text ve Türkçe analizörlüdür; `product_name.keyword` aynı ürünün tam adıyla gruplama içindir. Durum, kategori, yöntem ve kimlikler keyword olarak tanımlıdır.

**Nerede gösteririm?** [yardimci/es/mapping.json](yardimci/es/mapping.json); [yardimci/kibana/dashboard_objects.py → objects](yardimci/kibana/dashboard_objects.py#L79) — satır 79.

### S077. Türkçe analizör ne işe yarıyor?

**Cevap:** Ürün adı gibi metinlerin Türkçe dil işleme kurallarıyla analiz edilmesini sağlar. `match` sorgusu bu analizi kullanır. Bu yüzden Q03 yalnızca ham karakter karşılaştırması yapan bir term sorgusu değildir; ayrıca operator=and kullanılarak sorgu terimlerinin birlikte aranması istenir.

**Nerede gösteririm?** [yardimci/es/mapping.json](yardimci/es/mapping.json); [yardimci/es/queries.json → Q03](yardimci/es/queries.json#L4) — satır 4.

### S078. scaled_float ve scaling_factor 100 ne demek?

**Cevap:** Tutarların 100 ölçeğiyle, yani kuruş hassasiyeti hedefiyle indekslenmesini sağlar. Uygulama temel para alanlarında ikiden fazla ondalığı önce reddeder. Sum/avg sonuçları JSON’da kayan noktalı sayılar olarak dönebileceğinden ekranda sayı biçimlendirmesi yine önemlidir.

**Nerede gösteririm?** [yardimci/es/mapping.json](yardimci/es/mapping.json); [consumer.py → money](consumer.py#L35) — satır 35; [yardimci/kibana/dashboard_objects.py → metric](yardimci/kibana/dashboard_objects.py#L31) — satır 31.

### S079. Neden reddedilenler ayrı indekste?

**Cevap:** Geçersiz verinin satış analizlerini bozmamasını, ama hatanın nedeninin incelenebilmesini istiyoruz. Reddedilen belgenin şeması farklı: ham mesaj, neden, kaynak topic, partition, offset ve reddetme zamanı var. Bu yapı için ayrı Data View oluşturuyoruz.

**Nerede gösteririm?** [yardimci/es/rejected_mapping.json](yardimci/es/rejected_mapping.json); [consumer.py → prepare_record](consumer.py#L129) — satır 129; [yardimci/kibana/setup_kibana.py → main](yardimci/kibana/setup_kibana.py#L26) — satır 26.

### S080. raw_message neden index:false?

**Cevap:** Reddedilen mesajın içeriğini saklayıp belgeyi açınca göstermek istiyoruz, fakat bu ham metni ayrıca arama indeksine katmıyoruz. `_source` içinde tutulması ile aranabilir olması farklı şeylerdir. Hata açıklaması `reason` ise text olarak aranabilir.

**Nerede gösteririm?** [yardimci/es/rejected_mapping.json](yardimci/es/rejected_mapping.json).

### S081. Shard ve replica ayarlarınız ne?

**Cevap:** Uygulamanın iki indeksi tek primary shard ve sıfır replica ile oluşturuluyor. Bu tek Elasticsearch düğümlü yerel demo için seçildi. Sıfır replica, yedek kopya veya yüksek erişilebilirlik sağlamadığımız anlamına gelir. Kafka partition’ı ile Elasticsearch shard’ı farklı sistemlerin kavramlarıdır.

**Nerede gösteririm?** [yardimci/es/mapping.json](yardimci/es/mapping.json); [yardimci/es/rejected_mapping.json](yardimci/es/rejected_mapping.json); [docker-compose.yml](docker-compose.yml).

### S082. İndeks yoksa veya zaten varsa ne oluyor?

**Cevap:** `ensure_indices` indeks yoksa ilgili JSON mapping ile oluşturur. Varsa atlar; otomatik şema göçü yapmaz. Eşzamanlı oluşturma sırasında resource_already_exists_exception gelirse bunu tolere eder; diğer API hatalarını gizlemez.

**Nerede gösteririm?** [consumer.py → ensure_indices](consumer.py#L116) — satır 116.

### S083. Yazılan belge neden hemen sorguda görünmeyebilir?

**Cevap:** Elasticsearch arama görünürlüğü refresh mekanizmasına bağlıdır; yazım onayı ile aramada görünür olma aynı an olmak zorunda değildir. Sorgu betiği ve yükleme doğrulaması kontrol öncesi refresh çağırır. Canlı dashboard’da Kafka işleme, Elasticsearch refresh ve 5 saniyelik ekran yenilemesi birlikte gecikme oluşturur. Ayrıntı için son bölümdeki near-real-time kaynağına bakılabilir.

**Nerede gösteririm?** [yardimci/scripts/run_queries.py → main](yardimci/scripts/run_queries.py#L14) — satır 14; [yardimci/scripts/load_history.py → verify](yardimci/scripts/load_history.py#L70) — satır 70; [yardimci/kibana/dashboard_objects.py → objects](yardimci/kibana/dashboard_objects.py#L79) — satır 79.

## 8. On iki Query DSL sorgusunun savunması

### S084. Q01: Nakit ödemeleri nasıl buluyorsunuz?

**Cevap:** payment_method keyword alanında `term: cash` filtresi kullanıyoruz. Bu sorgu bütün nakit girişimlerini kapsar; ayrıca successful filtresi olmadığı için başarısız veya iptal girişimleri de eşleşebilir. size=5 yalnız döndürülen belge örneklerini sınırlar, bütün eşleşme sayısını beşe indirmez.

**Nerede gösteririm?** [yardimci/es/queries.json → Q01](yardimci/es/queries.json#L2) — satır 2; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S085. Q02: range sorgusunun sınırları neler?

**Cevap:** total_amount için gte=200 ve lte=500 kullanıyoruz; 200 ve 500 dahildir. Bu sorgu da tek başına ciro hesabı değildir, tutarı aralıkta olan ödeme girişimlerini bulur. gt/lt seçseydik sınır değerleri hariç olurdu.

**Nerede gösteririm?** [yardimci/es/queries.json → Q02](yardimci/es/queries.json#L3) — satır 3; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S086. Q03: term yerine neden match kullandınız? ★

**Cevap:** Ürün adını analiz edilen text alanda arıyoruz. Türk Kahvesi ifadesi Türkçe analizörden geçer; operator=and sorgudaki terimlerin birlikte aranmasını ister. Tam ürün adıyla aggregation yaparken bunun yerine product_name.keyword kullanılır.

**Nerede gösteririm?** [yardimci/es/queries.json → Q03](yardimci/es/queries.json#L4) — satır 4; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S087. Q04: bool içinde hangi koşulları birleştiriyorsunuz?

**Cevap:** Successful, card ve tutar en az 150 koşulları filter içinde birlikte aranır; Tatlı kategorisi must_not ile dışlanır. Filter koşulları burada eşleşme koşullarıdır, metinsel önem puanını artırma amacıyla kullanılmaz. must_not, bütün bool sorgusunu tersine çevirmek değildir.

**Nerede gösteririm?** [yardimci/es/queries.json → Q04](yardimci/es/queries.json#L5) — satır 5; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S088. Q05: Ortalama neyin ortalaması?

**Cevap:** Yalnız successful belgelerin total_amount ortalaması. Bu, ürünün ortalama birim fiyatı veya bütün girişimlerin ortalaması değildir. Her belge tek ürün çeşidi içeren ödeme girişimi olduğu için bunu çok ürünlü gerçek sepet ortalaması gibi tanımlamıyoruz.

**Nerede gösteririm?** [yardimci/es/queries.json → Q05](yardimci/es/queries.json#L6) — satır 6; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S089. Q06: Ciroyu nasıl hesaplıyorsunuz? ★

**Cevap:** Önce status=successful filtreleniyor, sonra total_amount üzerinde sum alınıyor. Failed/cancelled belgelerin tutarı kayıt üzerinde kalsa da bu toplama katılmaz. İade veya vergi muhasebesi modellemedik; buradaki ciro tanımı başarılı işlem tutarları toplamıdır.

**Nerede gösteririm?** [yardimci/es/queries.json → Q06](yardimci/es/queries.json#L7) — satır 7; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S090. Q07: Kategori bazında hem adet hem ciro nasıl hesaplanıyor? ★

**Cevap:** Successful kayıtlar category terms aggregation ile gruplandırılır. Her bucket içinde quantity sum satılan adedi, total_amount sum kategori cirosunu verir. doc_count ise o kategorideki belge/işlem sayısıdır; quantity toplamı ile aynı olmak zorunda değildir.

**Nerede gösteririm?** [yardimci/es/queries.json → Q07](yardimci/es/queries.json#L8) — satır 8; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S091. Q08: terms sorgusu ile terms aggregation aynı şey mi?

**Cevap:** Bu sorgumuzdaki terms bir aggregation: payment_method değerlerine göre bucket oluşturur ve başarılı ödemeleri sayar. Bir terms query ise bir alanın verilen değerlerden biriyle eşleşmesini filtreler. Q08 bir terms query örneği değildir.

**Nerede gösteririm?** [yardimci/es/queries.json → Q08](yardimci/es/queries.json#L9) — satır 9; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S092. Q09: date_histogram hangi alanı ve zaman aralığını kullanıyor? ★

**Cevap:** Successful belgeler ve timestamp için son 15 dakika koşulu seçilir. timestamp alanı 1 dakikalık sabit aralıklarla gruplanır; her bucket içinde tutar toplanır. min_doc_count=0 aradaki boş bucket’ları gösterebilir, ancak extended_bounds tanımlamadığımız için boş aralığın tamamını zorunlu olarak üretmez. Bütün dönem boşsa bucket listesi boş kalabilir.

**Nerede gösteririm?** [yardimci/es/queries.json → Q09](yardimci/es/queries.json#L10) — satır 10; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S093. Q10: stats ne döndürüyor?

**Cevap:** Successful belgelerin total_amount alanı için count, min, max, avg ve sum özetini verir. size=0 ham belgeleri istemediğimizi belirtir; aggregation hesaplamasını kapatmaz. Hiç eşleşme yoksa bazı metrikler null olabilir; bunu sıfır ciroyla aynı anlamda yorumlamamak gerekir.

**Nerede gösteririm?** [yardimci/es/queries.json → Q10](yardimci/es/queries.json#L11) — satır 11; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S094. Q11: Düzeltilmiş kayıtları nasıl kanıtlıyorsunuz?

**Cevap:** quality_status=REPAIRED term filtresi ve timestamp desc sıralaması kullanıyoruz. Son beş örnekte repairs alanı hangi alanların değiştiğini gösterir. Sıralama işlem zamanına göredir; bu yüzden yeniden işlenen eski bir olay sırf şimdi işlendi diye en üste çıkmayabilir.

**Nerede gösteririm?** [yardimci/es/queries.json → Q11](yardimci/es/queries.json#L12) — satır 12; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S095. Q12: Durum grafiğinde sayılanlar neler?

**Cevap:** status terms aggregation successful, failed ve cancelled belgelerin dağılımını verir. Reddedilen teknik kayıtlar başka indekste olduğundan bu dağılımın içinde değildir. Grafikteki durum dağılımı toplam ham Kafka mesajlarının birebir dağılımı diye sunulmamalıdır.

**Nerede gösteririm?** [yardimci/es/queries.json → Q12](yardimci/es/queries.json#L13) — satır 13; [yardimci/es/queries.http](yardimci/es/queries.http); [yardimci/docs/query-results.json](yardimci/docs/query-results.json).

### S096. Sorguları gerçekten çalıştırdığınızı nerede gösteriyorsunuz?

**Cevap:** `yardimci.scripts.run_queries` mapping’deki indeks üzerinde 12 sorguyu çalıştırır; timeout ve başarısız shard kontrolü yapar. Yanıtlar yürütme zamanı ile query-results.json dosyasına, Console biçimleri queries.http dosyasına yazılır. Notebook da aynı kaynak sorguları yeniden çalıştırır; kayıtlı çıktılar doğrulama anına aittir.

**Nerede gösteririm?** [yardimci/scripts/run_queries.py → main](yardimci/scripts/run_queries.py#L14) — satır 14; [yardimci/docs/query-results.json](yardimci/docs/query-results.json); [kafe_sunumu.ipynb](kafe_sunumu.ipynb).

## 9. Kibana, Discover ve dashboard

### S097. Data View, Discover ve Dashboard farkı ne? ★

**Cevap:** Data View hangi indeksin ve zaman alanının kullanılacağını tanımlar. Discover belgeleri ve alanları incelemek içindir. Dashboard ise birden çok görselleştirmeyi aynı ekranda toplar. Data View oluşturmak yeni Kafka topic’i veya yeni Elasticsearch indeksi oluşturmak değildir.

**Nerede gösteririm?** [yardimci/kibana/setup_kibana.py → main](yardimci/kibana/setup_kibana.py#L26) — satır 26; [yardimci/kibana/README.md](yardimci/kibana/README.md).

### S098. Data View isimleriniz ve zaman alanınız ne?

**Cevap:** Kafe Ödemeleri görünümü cafe-payments, Kafe Reddedilen Kayıtlar görünümü cafe-payments-rejected indeksini kullanır. İkisinde de alan adı timestamp; birincide ödeme zamanı, ikincide reddetme zamanı anlamındadır.

**Nerede gösteririm?** [yardimci/kibana/setup_kibana.py → main](yardimci/kibana/setup_kibana.py#L26) — satır 26; [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S099. İki dashboard neden var? ★

**Cevap:** Canlı görünüm son 15 dakikayı dakikalık ciroyla ve 5 saniye yenilemeyle gösterir. Geçmiş görünüm son tamamlanmış 30 günü saatlik ciroyla gösterir; otomatik yenilemesi kapalıdır. Uzun aralık için saatlik gruplama daha az bucket üretir.

**Nerede gösteririm?** [yardimci/kibana/dashboard_objects.py → objects](yardimci/kibana/dashboard_objects.py#L79) — satır 79; [yardimci/kibana/dashboard_objects.py → revenue_over_time](yardimci/kibana/dashboard_objects.py#L67) — satır 67.

### S100. Dashboard’da hangi sekiz panel var?

**Cevap:** Geçerli ödeme girişimi sayısı, successful ciro, ortalama successful ödeme, zamana göre ciro, successful ürün adetleri, successful ödeme yöntemi sayıları, işlem durumları ve CLEAN/REPAIRED veri kalitesi. Geçmiş görünümde zaman grafiği saatliktir; diğer yedi panelin tanımları canlı görünümle paylaşılır.

**Nerede gösteririm?** [yardimci/kibana/dashboard_objects.py → objects](yardimci/kibana/dashboard_objects.py#L79) — satır 79.

### S101. Grafikler hangi yöntemle oluşturuldu?

**Cevap:** Kibana’nın Vega görselleştirmeleri içinde Vega-Lite tanımları kullanılıyor. Tanımlar Elasticsearch aggregation sorgularını çalıştırıyor. `%context%` ve `%timefield%` ayarları dashboard filtresi ve zaman seçicisiyle bütünleşiyor. Ayrı yazılmış bir web arayüzü veya her yenilemede Python’da çizilen grafik yok.

**Nerede gösteririm?** [yardimci/kibana/dashboard_objects.py → data](yardimci/kibana/dashboard_objects.py#L13) — satır 13; [yardimci/kibana/dashboard_objects.py → spec](yardimci/kibana/dashboard_objects.py#L19) — satır 19.

### S102. Grafikler 5 saniyede bir yenilenince veriler kesin 5 saniyede gelir mi?

**Cevap:** Hayır. 5 saniye ekranın yenileme ayarıdır. Üretim aralığı, Kafka gönderim onayı, consumer işleme/poll süresi, indeksin arama görünürlüğü ve ağ gecikmesi de toplam gecikmeye katılır. Bu uygulamayı sert gerçek zaman garantisi olan sistem diye tanımlamıyoruz.

**Nerede gösteririm?** [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16; [consumer.py → run](consumer.py#L180) — satır 180; [yardimci/kibana/dashboard_objects.py → objects](yardimci/kibana/dashboard_objects.py#L79) — satır 79.

### S103. Canlı dashboard boşsa ilk ne kontrol edilir? ★

**Cevap:** Doğru dashboard, son 15 dakika filtresi, producer/consumer süreçleri ve güncel timestamp kontrol edilir. Yalnız geçmiş veri yüklenmişse canlı zaman penceresi boş olabilir. Güncel sunum notebook’u akışı durdurmaz; sürekli görünüm için ayrı terminalde python -m yardimci.scripts.run_demo açık tutulur. Tek başına boş grafik, bütün verilerin silindiği anlamına gelmez.

**Nerede gösteririm?** [kafe_sunumu.ipynb](kafe_sunumu.ipynb); [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16; [yardimci/kibana/README.md](yardimci/kibana/README.md).

### S104. KQL ile Query DSL aynı şey mi?

**Cevap:** KQL, Kibana’da belge filtrelemek için yazdığımız ifade dilidir; örneğin quality_status: "REPAIRED". Query DSL Elasticsearch’e gönderilen JSON sorgu yapısıdır ve aggregations gibi analizleri tanımlar. Ödevde istenen 12 sorguyu KQL değil Query DSL olarak hazırladık.

**Nerede gösteririm?** [yardimci/kibana/README.md](yardimci/kibana/README.md); [yardimci/es/queries.json](yardimci/es/queries.json).

### S105. Dashboard’daki kalite grafiğinde REJECTED neden yok?

**Cevap:** O grafik cafe-payments indeksindeki quality_status alanını gruplar; orada CLEAN ve REPAIRED vardır. REJECTED kayıtlar ayrı indekstedir. Bunları ikinci Data View ile Discover’da reason ve raw_message alanları üzerinden gösteriyoruz.

**Nerede gösteririm?** [yardimci/kibana/dashboard_objects.py → objects](yardimci/kibana/dashboard_objects.py#L79) — satır 79; [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S106. Kibana nesneleri nasıl taşınıyor ve tarih filtresi neden değişebilir?

**Cevap:** Kurulum API üzerinden nesneleri oluşturur ve Kibana export API’sinden saved-objects.ndjson alır. Bu dosya indeks verisini içermez. Geçmiş dashboard göreli now-30d/d ile now-1d/d aralığı kullanır; gün değiştikçe pencere ilerler. Sabit yüklemeyi tekrar incelemek için rapordaki başlangıç/bitiş tarihleri seçilir.

**Nerede gösteririm?** [yardimci/kibana/setup_kibana.py → main](yardimci/kibana/setup_kibana.py#L26) — satır 26; [yardimci/kibana/dashboard_objects.py → objects](yardimci/kibana/dashboard_objects.py#L79) — satır 79; [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json).

## 10. Geçmiş veri, hızlandırma ve ölçüm

### S107. 100.000 veri nasıl oluşturuldu ve hangi tarihler arasındaydı?

**Cevap:** generate_history son tamamlanmış 30 yerel gün içinden ağırlıklı gün ve saat seçer. Kayıtlı yükleme 29 Kasım 2026 00.00 dahil, 29 Aralık 2026 00.00 hariç Türkiye saati aralığındadır. Yeni çalıştırmada dönem o günün tarihine göre yeniden hesaplanır; CSV’den okuma yapılmaz.

**Nerede gösteririm?** [yardimci/scripts/historical_payments.py → generate_history](yardimci/scripts/historical_payments.py#L14) — satır 14; [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json).

### S108. Geçmiş veri neden eşit dağıtılmadı?

**Cevap:** Daha anlamlı zaman ve ürün grafikleri oluşturmak için saat ağırlıkları, hafta sonu için 1,3 ağırlığı, sabah kahve ve 14–18 saatlerinde tatlı seçimi için 4 ağırlığı kullanılıyor. Bunlar işletmeden ölçülmüş istatistikler değil, açıklanabilir simülasyon varsayımlarıdır.

**Nerede gösteririm?** [yardimci/scripts/historical_payments.py → generate_history](yardimci/scripts/historical_payments.py#L14) — satır 14; [yardimci/tests/test_history.py → test_dates_prices_and_hourly_product_pattern](yardimci/tests/test_history.py#L15) — satır 15.

### S109. Seed aynıysa bütün kayıtlar aynı mı olur?

**Cevap:** Sabit seed ve aynı tarih sınırı, geçmiş üretimdeki rastgele seçimleri tekrarlanabilir yapar. Fakat payment_id UUID4 ile üretilir; tamamen aynı kayıt dosyasını veya aynı kimlikleri garanti etmez. Her yeni yüklemede run_id/topic/grup da yenidir. Canlı üretici için sabit seed zorlamıyoruz.

**Nerede gösteririm?** [yardimci/scripts/historical_payments.py → generate_history](yardimci/scripts/historical_payments.py#L14) — satır 14; [producer.py → generate_payment](producer.py#L29) — satır 29; [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88.

### S110. 100.000 kaydı doğrudan Elasticsearch’e mi bastınız? ★

**Cevap:** Hayır. Geçmiş producer Kafka’ya gönderdi, ayrı consumer topic’ten okuyarak aynı doğrulama kurallarını ve bulk yazımını kullandı. Kontrol amacıyla yapılan mget/refresh işlemleri Kafka hattını atlayarak ana veri yüklemesi yapmak değildir.

**Nerede gösteririm?** [yardimci/scripts/load_history.py → publish](yardimci/scripts/load_history.py#L28) — satır 28; [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88; [consumer.py → consume_batch](consumer.py#L153) — satır 153.

### S111. Toplu producer ile canlı producer arasındaki performans farkı ne? ★

**Cevap:** Canlı producer her mesajın onayını bekleyip aralık kadar uyur. Geçmiş yükleyici çok sayıda send çağrısını önce kuyruğa alır, sınırlı pending grubu için future sonuçlarını bekler. linger_ms=10 ve batch_size=65536 gönderimleri birleştirmeyi destekler. Producer batch_size byte, consumer batch-size kayıt sayısıdır.

**Nerede gösteririm?** [yardimci/scripts/load_history.py → publish](yardimci/scripts/load_history.py#L28) — satır 28; [producer.py → run](producer.py#L109) — satır 109.

### S112. 100.000 kaydın tamamının ulaştığını nasıl doğruladınız? ★

**Cevap:** Gönderim future’larının Kafka onaylarını topladık. Consumer’ın commit sonrasında yazdığı günlük satırı sayısını denetledik. Sonra her beklenen Elasticsearch belge kimliğini mget ile kontrol ettik; geçerli belgelerde kalite alanını da karşılaştırdık. Yalnız toplam sayının artmasına bakarak başarı ilan etmedik. Bu kontrol her alanın bağımsız denetimi veya yükte oluşabilecek her arızanın testi değildir.

**Nerede gösteririm?** [yardimci/scripts/load_history.py → publish](yardimci/scripts/load_history.py#L28) — satır 28; [yardimci/scripts/load_history.py → verify](yardimci/scripts/load_history.py#L70) — satır 70; [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88.

### S113. 100.000 kaydın sonucu ve süre neydi? ★

**Cevap:** Kayıtlı çalıştırmada 88.041 CLEAN, 7.955 REPAIRED, 4.004 REJECTED oluştu; toplam 100.000 olaydır. Rapor 100.000 Kafka onayı, 100.000 commit edilmiş mesaj ve 100.000 doğrulanan belge gösterir. Süre 30,48 saniyedir; bu makinedeki tek çalıştırmanın ölçümüdür, sürekli performans garantisi değildir.

**Nerede gösteririm?** [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json).

### S114. %12 hata verdiniz, neden %12 reddedilmedi?

**Cevap:** Hata oranı, bir hata enjekte etme olasılığıdır. Altı modun dördü onarılabilir, ikisi reddedilir; bu nedenle enjekte edilen hataların bir bölümü REPAIRED olur. Rastgele seçim nedeniyle sonuç tam yüzdelere eşit olmak zorunda değildir. Ödeme durumunun failed/cancelled seçilmesi ise ayrı bir iş olayıdır.

**Nerede gösteririm?** [producer.py → inject_fault](producer.py#L66) — satır 66; [yardimci/scripts/load_history.py → publish](yardimci/scripts/load_history.py#L28) — satır 28; [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json).

### S115. Büyük yüklemeyi yeniden çalıştırmak güvenli mi? ★

**Cevap:** Varsayılan rapor dosyası varsa yükleyici yeni veri göndermeden durur. Farklı --output vermek yeni run_id, UUID’ler ve topic ile ek veri üretir; öncekinin idempotent tekrarı değildir. Başarısız yüklemenin mevcut Kafka mesajlarını yeniden işlemek için rapordaki aynı topic/grup ile consumer çalıştırılabilir; bu, eksik üretilmiş mesajları kendiliğinden üretmez.

**Nerede gösteririm?** [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88; [README.md](README.md).

### S116. Bütün 100.000 kayıt tek seferde belleğe alınıyor mu?

**Cevap:** Ödeme generator’ı yield ile kayıtları tek tek üretir; pending gönderimler batch boyutuyla sınırlanır. Ancak doğrulama için expected belge kimliği/kalite listesi tüm yükleme boyunca tutulur; bu bölüm kayıt sayısıyla büyür. Dolayısıyla sistemin toplam belleğinin sabit olduğunu söylememeliyim; çok daha büyük yüklerde doğrulama manifestini diskten akıtmak düşünülebilir.

**Nerede gösteririm?** [yardimci/scripts/historical_payments.py → generate_history](yardimci/scripts/historical_payments.py#L14) — satır 14; [yardimci/scripts/load_history.py → publish](yardimci/scripts/load_history.py#L28) — satır 28; [yardimci/scripts/load_history.py → verify](yardimci/scripts/load_history.py#L70) — satır 70.

## 11. Testler, çalıştırma ve sunum sırasında müdahale

### S117. Hangi testleri yazdınız?

**Cevap:** Üretimde tutar/kimlik kontrolü, yarım kuruş yuvarlama, onarılabilir hatalar, geçersiz alanlar, zaman dönüşümü, başarısız ödeme ayrımı, bozuk JSON/UTF-8/tombstone, yazımdan sonra commit, yazım hatasında commit etmeme, idempotent kimlik, geçmiş tarih/ürün dağılımı ve bulk kısmi hata senaryoları var. Bu sürümde 20 birim testi bulunuyor; sayı yeni testlerle değişebilir.

**Nerede gösteririm?** [yardimci/tests/test_payment_generator.py](yardimci/tests/test_payment_generator.py); [yardimci/tests/test_payment_validation.py](yardimci/tests/test_payment_validation.py); [yardimci/tests/test_payment_consumer.py](yardimci/tests/test_payment_consumer.py); [yardimci/tests/test_history.py](yardimci/tests/test_history.py).

### S118. Mock test ile gerçek uçtan uca test farkı ne?

**Cevap:** Mock test dış servise bağlanmadan çağrı sırasını veya hata davranışını denetler. Örneğin bulk hata verdiğinde commit çağrılmamasını kontrollü test ederiz. verify_pipeline gerçek Kafka ve Elasticsearch üzerinde dokuz senaryo gönderip saklanan sonuçları kontrol eder; tarihsel yükleyici de büyük yükü gerçekten doğrular.

**Nerede gösteririm?** [yardimci/tests/test_history.py → test_bulk_partial_failure_never_commits](yardimci/tests/test_history.py#L41) — satır 41; [yardimci/scripts/verify_pipeline.py → main](yardimci/scripts/verify_pipeline.py#L23) — satır 23; [yardimci/docs/validation-examples.json](yardimci/docs/validation-examples.json).

### S119. Birim testlerini nasıl çalıştırırsın?

**Cevap:** Proje kökünde `.\.venv\Scripts\python.exe -m unittest discover -s yardimci/tests -v` komutunu çalıştırırım. Profesyonel sunum notebook’unda test çalıştırma hücresi bulunmaz; testler terminalden ayrı yürütülür. Birim testleri için gerçek Kafka/Elasticsearch açılması gerekmez; notebook’un diğer veri akışı hücreleri için gerekir.

**Nerede gösteririm?** [kafe_sunumu.ipynb](kafe_sunumu.ipynb); [README.md](README.md).

### S120. Dokuz uçtan uca senaryo hangileri?

**Cevap:** Bir temiz kayıt, altı kontrollü hata modu, bir failed ve bir cancelled ödeme. Altı hata modunun dördü onarılır, ikisi reddedilir; sonuç üç CLEAN, dört REPAIRED ve iki reddedilen örnektir. Kontrol ayrıca aynı kimlikle yeniden yazımın mükerrer belge oluşturmamasını denetler.

**Nerede gösteririm?** [yardimci/scripts/verify_pipeline.py → main](yardimci/scripts/verify_pipeline.py#L23) — satır 23; [yardimci/docs/validation-examples.json](yardimci/docs/validation-examples.json).

### S121. Jupyter mı sistemi çalıştırıyor, yoksa sadece ekran görüntüsü mü? ★

**Cevap:** Notebook mevcut modülleri içe aktarır; örnek üretir, doğrulama yapar, bir kontrollü mesajı Kafka’ya gönderir, mevcut producer/consumer akışını gözler ve Query DSL sorgularını gerçek Elasticsearch’e gönderir. Birim testleri sunumdan ayrı olarak terminalden çalıştırılır. Discover ve canlı grafikler verilen bağlantılardan tarayıcıda gösterilir. Notebook çıktılarının kaydedilmiş hali de canlı servis yanıtı gibi sunulmamalıdır.

**Nerede gösteririm?** [kafe_sunumu.ipynb](kafe_sunumu.ipynb); [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16.

### S122. Sunum boyunca akışı nasıl açık tutarım; eski 20 saniyelik demo ne oldu? ★

**Cevap:** Güncel sunum notebook’u mevcut akışı izler ve ikinci sürekli süreç başlatmaz. Önceki süreli notebook demosu ana sunumdan kaldırıldı. Sunumdan önce ayrı terminalde python -m yardimci.scripts.run_demo açar ve Kibana gösterimi bitene kadar açık bırakırım. Akış durursa yeni kayıt gelmez; son kayıtlar 15 dakikalık pencereden çıktığında canlı görünüm boşalabilir. Aynı anda ikinci demo başlatmam.

**Nerede gösteririm?** [kafe_sunumu.ipynb](kafe_sunumu.ipynb); [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16.

### S123. Docker Compose neyi kolaylaştırıyor? ★

**Cevap:** Kafka, Elasticsearch ve Kibana imajlarını, ağlarını, portlarını, ortam ayarlarını ve volume’larını tek tanımda başlatmayı sağlar. Python producer/consumer bu compose dosyasında servis değildir; bilgisayardaki sanal ortamda çalışır. Compose servislerini açmak tek başına ödeme üretmeye başlamaz.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml); [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16.

### S124. kafka-init Exited (0) görünüyorsa hata mı?

**Cevap:** Hayır. Topic oluşturma işini başarıyla tamamlayıp çıkması beklenir. Ana üç servis için sağlıklı çalışma beklenir. depends_on koşulları Kafka ve Elasticsearch hazır olduktan ve init tamamlandıktan sonra Kibana’nın başlamasını düzenler; her tür sonraki çalışma hatasını kendiliğinden çözmez.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml).

### S125. Kapatıp açınca veriler kaybolur mu, GitHub’da veriler var mı?

**Cevap:** Kafka, Elasticsearch ve Kibana verileri named volume’larda kalır; süreç durdurmak normalde bu volume’ları silmez. GitHub kodu, sorguları, raporları ve dışa aktarımı taşır; tüm Kafka/Elasticsearch veri deposunu taşımaz. Volume silme veya disk kaybı ise farklıdır; bunu yedekleme garantisi gibi anlatmıyoruz.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml); [README.md](README.md); [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json).

### S126. Loglar nerede, bir şey bozulursa ne açarsın?

**Cevap:** Canlı producer/consumer çıktıları logs/producer.jsonl ve logs/consumer.jsonl; hataları ayrı *-errors.log dosyalarındadır. Geçmiş yükleme logs/history-<run_id> dosyaları kullanır. Demo yeniden başlarken canlı logları yeniler; bunlar kalıcı ve değişmez audit arşivi değildir. Docker servisleri için compose logs kullanırım.

**Nerede gösteririm?** [yardimci/scripts/run_demo.py → main](yardimci/scripts/run_demo.py#L16) — satır 16; [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88; [README.md](README.md).

### S127. Sunumda Kafka veya Elasticsearch kapalıysa ne yaparsın?

**Cevap:** Önce Docker Desktop ve compose ps kontrol edilir. Producer Kafka’ya bağlanamazsa gönderimi başarılı saymaz. Consumer Elasticsearch yazımında hata alırsa commit etmeden durabilir; servisi düzelttikten sonra aynı group ile yeniden başlatırım. Bu sürümde her durumda otomatik ve sonsuz yeniden başlatma mekanizması yoktur.

**Nerede gösteririm?** [producer.py → main](producer.py#L140) — satır 140; [consumer.py → main](consumer.py#L223) — satır 223; [docker-compose.yml](docker-compose.yml).

### S128. Aynı kod başka bilgisayarda nasıl açılır? ★

**Cevap:** README’ye göre Docker servisleri açılır, Python sanal ortamı ve requirements kurulur. Veriler o bilgisayara kendiliğinden gelmez; gerekiyorsa geçmiş yükleme yeni rapor yolu ile yapılır, indeksler hazırlanır ve Kibana kurulur. Depodaki completed historical-load.json o makinede veri bulunduğunun kanıtı değildir; rapor dosyasını mevcut yerel indeksle karıştırmamalıyım.

**Nerede gösteririm?** [README.md](README.md); [requirements.txt](requirements.txt); [requirements.txt](requirements.txt); [requirements.txt](requirements.txt).

## 12. Zorlayıcı takip soruları ve sınırları dürüst anlatma

### S129. Üretim ortamına hazır mı? ★

**Cevap:** Bu sürüm yerel eğitim demosudur. Kafka tek broker ve RF=1; Elasticsearch tek düğüm ve uygulama indekslerinde replica=0. Elasticsearch kimlik doğrulaması kapalı, Kafka plaintext; portlar localhost’a bağlı. Üretimde güvenli erişim, yedeklilik, yedekleme, izleme, kapasite ve iş kuralı doğrulaması ayrıca tasarlanmalıdır.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml); [yardimci/docs/final-report.md](yardimci/docs/final-report.md).

### S130. 403/404/500 kayıtları varken neden dashboard testi başarılı?

**Cevap:** Kaydedilen hatalar kullanıcı profili, ürün tanıtım/deneme ve yardımcı Streams/Assistant uçlarına ait. Streams 500 yanıtında eksik encryptedSavedObjects encryptionKey açıkça görüldü; Assistant 500 için aynı nedeni kesinleştirmedik. Kibana overall available, dashboard ve grafik akışı çalışabiliyor. Bütün hataların çözüldüğünü veya bütün yardımcı özelliklerin sorunsuz olduğunu söylememeliyim.

**Nerede gösteririm?** [yardimci/docs/browser-verification.json](yardimci/docs/browser-verification.json); [docker-compose.yml](docker-compose.yml); [yardimci/docs/screenshots/dashboard-live.png](yardimci/docs/screenshots/dashboard-live.png).

### S131. Bu yapı daha çok veriye nasıl ölçeklenir?

**Cevap:** Topic partition kapasitesi, aynı gruptaki consumer sayısı, batch boyutları ve Elasticsearch yazım kapasitesi birlikte ölçülür. Tek broker’ın partition sayısını artırmak tek başına bütün sistemi dağıtık/yedekli yapmaz. Bu projede büyük yükü tek makinede denedik; çok makineli ölçekleme ve arıza dayanıklılığı testi yapmadık.

**Nerede gösteririm?** [docker-compose.yml](docker-compose.yml); [consumer.py → main](consumer.py#L223) — satır 223; [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json).

### S132. Kafka ve Elasticsearch farklı hızlarda çalışırsa ne olur?

**Cevap:** Üretim tüketimden hızlıysa Kafka’da bekleyen mesajlar ve consumer lag artabilir. Batch işleme bu projedeki yazım maliyetini düşürür, ama sınırsız kapasite yaratmaz. Broker diski, retention, consumer işleme süresi ve Elasticsearch hata oranı izlenmelidir; bu sürümde kapsamlı lag alarm sistemi kurulu değildir.

**Nerede gösteririm?** [consumer.py → run](consumer.py#L180) — satır 180; [yardimci/scripts/load_history.py → publish](yardimci/scripts/load_history.py#L28) — satır 28; [docker-compose.yml](docker-compose.yml).

### S133. Yükleyicinin gönderiminde timeout oluşursa kesin mesaj kayboldu mu?

**Cevap:** Kesin diyemem; istemci timeout aldığında broker tarafındaki nihai sonucu her durumda buradan çıkaramayız. Yükleyici hatalı çalıştırmayı completed diye raporlamaz. Yeni run ile bütün veriyi üretmek yeni UUID’ler oluşturur; bu yüzden belirsiz bir yüklemeyi düşünmeden yeniden eklemek yerine rapor/topic/grup ve mevcut belgeler incelenmelidir.

**Nerede gösteririm?** [yardimci/scripts/load_history.py → publish](yardimci/scripts/load_history.py#L28) — satır 28; [yardimci/scripts/load_history.py → main](yardimci/scripts/load_history.py#L88) — satır 88.

### S134. Tarihsel olay zamanı ile işlenme zamanı farkı ne? ★

**Cevap:** Geçerli belgede timestamp olay zamanıdır; geçmiş mesaj bugün işlense de geçen ayın saatine yazılabilir. Reddedilen belgede timestamp reddetme zamanıdır. Bu nedenle aynı yüklemenin geçerli ve reddedilen grafiklerini aynı tarih aralığında saymak farklı sonuçlar verebilir; geçmişteki eksik olay zamanını sonradan uydurmuyoruz.

**Nerede gösteririm?** [yardimci/scripts/historical_payments.py → generate_history](yardimci/scripts/historical_payments.py#L14) — satır 14; [consumer.py → prepare_record](consumer.py#L129) — satır 129.

### S135. Geçmiş veri ile canlı veri aynı anda görülebilir mi?

**Cevap:** İkisi aynı geçerli ödeme indeksinde bulunur; dashboard zaman filtresi hangi belgelerin görüneceğini seçer. Canlı görünümde bütün 100.000 geçmiş olayın görünmemesi beklenir. İndeksteki toplam belge sayısı, 30 günlük görünümdeki sayı ve successful satış sayısı farklı kapsamları sayabilir.

**Nerede gösteririm?** [yardimci/kibana/dashboard_objects.py → objects](yardimci/kibana/dashboard_objects.py#L79) — satır 79; [yardimci/docs/historical-load.json](yardimci/docs/historical-load.json).

### S136. Sistem parayı doğru tahsil ettiğini veya sahteciliği tespit ettiğini kanıtlıyor mu?

**Cevap:** Hayır. Gerçek tahsilat, banka doğrulaması, fraud modeli veya müşteri kimlik doğrulaması yok. Temel alan kuralları ve tutar tutarlılığı kontrol ediliyor. Ödeme durumları simülasyonda seçiliyor. Teknik geçerlilik ile gerçek dünyadaki ticari doğruluk farklıdır.

**Nerede gösteririm?** [producer.py → generate_payment](producer.py#L29) — satır 29; [consumer.py → normalize_payment](consumer.py#L42) — satır 42.

## 13. Sunum provası: adım adım gösterim

Bu bölüm soru bankasının uygulamalı karşılığıdır. Komutları **proje kökünde** çalıştır. Canlı akış zaten açıksa ikinci demo başlatma. Bu rehberi hazırlarken yeni veri yüklemesi veya servis durdurma işlemi yapılmadı.

### A. Bir dakikalık açılış

> Kafe ödeme girişimlerini simüle eden bir gerçek zamanlı veri hattı geliştirdim. Producer Kafka’ya JSON mesaj gönderiyor. Consumer veriyi doğrulayıp güvenli hataları düzeltiyor; geçerli ve reddedilen kayıtları iki Elasticsearch indeksinde saklıyor. Offset’i yazım başarılı olduktan sonra ilerletiyor. On iki Query DSL sorgusu ve Kibana üzerinde canlı/geçmiş dashboard hazırladım. Ayrıca 100.000 geçmiş olayın Kafka üzerinden yüklenmesini ve kayıt kimliklerini doğruladım.

### B. Altı durakta kod göster

1. `producer.py` → `generate_payment`: bir kaydın alanlarını ve kuruş hesabını anlat.
2. `producer.py` → `run`: JSON → UTF-8 → send → onay sırasını göster.
3. `consumer.py` → `normalize_payment`: eksik toplam ve düzeltilemeyen negatif adet örneğini anlat.
4. `consumer.py` → `prepare_record`, `consume_record`: iki indeks ve index() → commit sırasını göster; geçmiş yükleme sorulursa consume_batch açılır.
5. `yardimci/es/queries.json` → Q03, Q06, Q07, Q09: metin arama, ciro, gruplama ve zaman analizi örneklerini açıkla.
6. Notebook ve Kibana: düzeltilen kayıt, reddetme nedeni ve canlı artışı göster.

### C. Örnek kaydı zihninden işle

Adet **2**, birim fiyat **100 TL**, indirim **10 TL**, toplam **eksik** olsun.

- Consumer adet/fiyat/indirimi doğrular.
- Toplamı `2 × 100 − 10 = 190 TL` hesaplar.
- `repairs` içinde `total_amount`, kalite durumunda `REPAIRED` oluşur.
- `_id = payment_id` ile geçerli indekse yazılır.
- Batch'in bütün yazımları başarılıysa ilgili partition için sonraki offset commit edilir.
- Status `successful` ise ciroya 190 TL katılır. Status `failed` ise belge geçerli olabilir, fakat ciroya katılmaz.
- Adet **−2** olsaydı tahmin edilmez, hata nedeni ile reddedilen indekse alınırdı.

### D. Gerekli komutlar

Servis durumunu görmek:

```powershell
docker compose ps -a
```

Servisler kapalıysa açmak:

```powershell
docker compose up -d --wait
```

Notebook'u açmak:

```powershell
.\.venv\Scripts\python.exe -m jupyterlab kafe_sunumu.ipynb
```

Sürekli canlı akış; **ikinci bir demo çalışmıyorsa**:

```powershell
.\.venv\Scripts\python.exe -m yardimci.scripts.run_demo
```

Sınırlı demo:

```powershell
.\.venv\Scripts\python.exe -m yardimci.scripts.run_demo --duration 60 --interval 0.2
```

Testler:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s yardimci/tests -v
```

Sorguları yeniden çalıştırmak; sonuç dosyasını günceller:

```powershell
.\.venv\Scripts\python.exe -m yardimci.scripts.run_queries
```

Hata günlüklerini görmek:

```powershell
Get-Content logs/consumer-errors.log -Tail 20
Get-Content logs/producer-errors.log -Tail 20
docker compose logs --tail 30 kibana
```

Geçmiş yüklemenin tekrar komutu, varsayılan rapor zaten varsa veri eklemeden durur. **Sunum için 100.000 kaydı yeniden üretmeye gerek yok.** Başka bilgisayarda yeniden yükleme gerekiyorsa README'deki yeni rapor yolu açıklamasını kullan; yeni yükleme yeni veriler ekler.

### E. Açık tutulacak ekranlar

- [Çalıştırılabilir notebook](kafe_sunumu.ipynb)
- [Canlı dashboard](http://localhost:5601/app/dashboards#/view/cafe-live-dashboard)
- [30 günlük geçmiş dashboard](http://localhost:5601/app/dashboards#/view/cafe-history-dashboard)
- [Discover](http://localhost:5601/app/discover#/view/cafe-payments-discover)
- [100.000 kayıt yükleme kanıtı](yardimci/docs/historical-load.json)
- [Ham ve düzeltilmiş örnekler](yardimci/docs/validation-examples.json)
- [Sorgu sonuçları](yardimci/docs/query-results.json)

### F. Kullanmaman gereken iddialar

| Yanlış veya aşırı iddia | Doğru ifade |
| --- | --- |
| Üç partition, üç yedek kopya demek | Üç partition var; replication factor 1 |
| acks=all tüm hattı exactly-once yapar | Broker onayı ile iki sistem arasındaki atomiklik farklıdır |
| earliest her seferinde baştan okur | Geçerli commit varsa oradan devam edilir |
| Bulk hata alınca bütün yazımlar geri alınır | Kısmi yazım olabilir; offset commit edilmez |
| failed kayıt teknik olarak bozuktur | Ödeme sonucu ile veri kalitesi farklıdır |
| %12 hata, %12 reddedilen kayıt demek | Hataların bir bölümü onarılır |
| 100.000 olay, 100.000 başarılı satış demek | CLEAN/REPAIRED/REJECTED ve status kapsamları ayrı |
| Seed bütün UUID'leri de sabitler | UUID4 ayrıca üretiliyor |
| 30 saniye her bilgisayarda garanti | 30,48 saniye kayıtlı tek çalıştırmanın ölçümü |
| GitHub'da tüm Elasticsearch verisi var | Veriler Docker volume'larında; repoda kod ve raporlar var |
| Kabul edilen her kaydın tüm eski değerleri saklanıyor | repairs alan adlarını tutar; tam audit günlüğü değil |
| Bütün veri doğruluk problemleri yakalanıyor | Tanımlı alan ve tutar kuralları denetleniyor |
| Dashboard 5 saniye yenileniyorsa gecikme kesin 5 saniye | Hattın diğer gecikmeleri de var |
| Bütün yardımcı Kibana hataları çözülmüş | Temel grafikler çalıştı; kayıtlı yardımcı uç hataları mevcut |

### G. Kendini sınama

Dosyaları kapatıp şu soruları sesli cevapla: Bir ödeme nasıl oluşur? Kafka neden var? Eksik toplam nasıl düzelir? Negatif adet neden tahmin edilmez? Yazım hatasında commit neden yapılmaz? Kısmi bulk başarısında hangi kayıtlar tekrar işlenebilir? Aynı ID ne sağlar, ne sağlamaz? `term` ve `match` neden farklı? Ciro neden yalnız successful? Son 15 dakika boşken 100.000 kaydın nerede olduğunu nasıl gösterirsin?

Bu sorularda açıklayamadığın adımın kaynak dosyasını açıp fonksiyonu baştan sona incele; yalnız cevabı ezberlemekle yetinme.

## 14. Teknik doğrulama kaynakları

Projedeki davranışlar yerel kaynak koddan kontrol edilmiştir. Satır numaraları bu rehber oluşturulurken alınmıştır; kod değişirse fonksiyon adını arayarak konumu bul.

- [Apache Kafka 3.9 tasarımı: teslim semantiği ve replikasyon](https://kafka.apache.org/39/design/design/) — partition sırası, tüketim ilerlemesi ve broker replikasyonunun arka planı.
- [Elasticsearch 8.19 near-real-time arama](https://www.elastic.co/guide/en/elasticsearch/reference/8.19/near-real-time.html) — yazım onayı ile arama görünürlüğü arasındaki refresh ayrımı.
- [Elasticsearch Query DSL](https://www.elastic.co/guide/en/elasticsearch/reference/8.19/query-dsl.html) — sorgu kavramlarının resmî açıklaması.
- [Kibana Vega](https://www.elastic.co/guide/en/kibana/8.19/vega.html) — grafiklerin Elasticsearch sorguları ve dashboard zaman filtresiyle ilişkisi.

Bu rehber hocanın sorabileceği her olası soruyu garanti etmez; verilen ödevin gereksinimlerini, mevcut kodun yapısını, gerçek hata yollarını ve önemli sınırlamaları kapsayan bir çalışma bankasıdır.
