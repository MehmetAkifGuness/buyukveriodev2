# Kibana kullanımı

Önce kök README'deki altyapı ve consumer doğrulamasını çalıştırın, ardından:

```powershell
.\.venv\Scripts\python.exe -m yardimci.kibana.setup_kibana
```

## Data View

Stack Management → Data Views altında iki görünüm bulunur:

| Ad | İndeks | Zaman alanı |
| --- | --- | --- |
| Kafe Ödemeleri | `cafe-payments` | `timestamp` |
| Kafe Reddedilen Kayıtlar | `cafe-payments-rejected` | `timestamp` |

İlkinde zaman işlem zamanıdır; reddedilen kayıtlarda consumer'ın reddetme zamanıdır.
Kurulum kodu varsayılan görünümü Kafe Ödemeleri olarak ayarlar.

## Discover

[Kayıtlı görünümü açın](http://localhost:5601/app/discover#/view/cafe-payments-discover).
Ürün, adet, tutar, ödeme yöntemi, işlem durumu ve kalite alanları sütunlardadır.
Bir satırı genişleterek `repairs` ve tüm belgeyi inceleyin.

Örnek KQL filtreleri:

```text
quality_status: "REPAIRED"
status: "successful" and payment_method: "card"
total_amount >= 200
product_name: "Türk Kahvesi"
```

Data View seçicisinden Kafe Reddedilen Kayıtlar'a geçerek `reason` ve
`raw_message` alanlarını inceleyin. Dashboard'daki kalite grafiği geçerli indeksteki
CLEAN/REPAIRED ayrımını gösterir; reddedilen kayıtlar bu toplamın dışındadır.

Sağ üstten son 15 dakika veya daha geniş bir aralık seçin. Refresh ayarından
5 saniyelik otomatik yenilemeyi açarak akış sırasında yeni satırları izleyin.

## Dashboard

[Kafe Canlı Ödeme Analizi](http://localhost:5601/app/dashboards#/view/cafe-live-dashboard)
son 15 dakikayı gösterir, 5 saniyede bir kendini yeniler.

| Panel | Hesaplama |
| --- | --- |
| Geçerli ödeme girişimi | `cafe-payments` belge sayısı |
| Başarılı ödemelerden ciro | Başarılı işlemlerde `sum(total_amount)` |
| Ortalama başarılı ödeme | Başarılı işlemlerde `avg(total_amount)` |
| Dakikalık ciro | Başarılı işlemlerde 1 dakikalık histogram ve tutar toplamı |
| En çok satılan ürünler | Başarılı işlemlerde ürün bazında `sum(quantity)` |
| Ödeme yöntemi | Başarılı nakit/kart işlemlerinin sayısı |
| İşlem durumları | Başarılı, başarısız ve iptal girişim sayıları |
| Veri kalitesi | CLEAN ve REPAIRED belge sayıları |

Grafikler Kibana'nın Vega desteğiyle Elasticsearch sorgularını çalıştırır;
dashboard zaman aralığı ve KQL filtreleri bütün panellere uygulanır.
Vega grafik dilinin şema adresi dışında harici veri kaynağı kullanılmaz.
Ham fiyatlar TL cinsindedir, ciro ve ortalama panelleri TL olarak adlandırılmıştır.

Canlı demoyu ayrı terminalde başlatın:

```powershell
.\.venv\Scripts\python.exe -m yardimci.scripts.run_demo
```

## Dışa aktarım ve yeniden kurulum

### Geçmiş veri görünümü

[Kafe 30 Günlük Ödeme Analizi](http://localhost:5601/app/dashboards#/view/cafe-history-dashboard)
son tamamlanmış 30 günü gösterir. Ciro grafiği uzun dönem için saatlik bucket
kullanır; diğer 7 panel canlı dashboard ile paylaşılır. Otomatik yenileme kapalıdır.
Geçmiş veriler simülasyondur. Yeni güne geçildiğinde göreli tarih aralığı ilerler;
yükleme raporundaki sabit tarihleri seçerek aynı veri kümesini tekrar inceleyebilirsiniz.

`saved-objects.ndjson`, kurulum sonrasında Kibana export API'sinden alınır;
2 dashboard, toplam 9 farklı grafik, Discover görünümü ve 2 Data View içerir. Aynı Kibana 8.19.27
sürümünde Stack Management → Saved Objects → Import ile taşınabilir.
İndeks verileri dışa aktarımın içinde değildir; yeni ortamda producer/consumer'ı
da çalıştırın. Kurulum betiğini tekrar çalıştırmak, bu projeye ait nesneleri
tanımlarına geri döndürür; elle yapılan panel değişikliklerinin üzerine yazar.

Kaynaklar: [Kibana Vega](https://www.elastic.co/guide/en/kibana/8.19/vega.html),
[Data View API](https://www.elastic.co/docs/api/kibana/v8/operation/operation-createdataviewdefaultw),
[Saved Objects Export API](https://www.elastic.co/docs/api/kibana/v8/operation/operation-exportsavedobjectsdefault).
