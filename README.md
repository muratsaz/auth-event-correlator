# Geç Gelen Güvenlik Olaylarını İlişkilendirme

Dağıtık güvenlik loglarında olayların sırasız (out-of-order), geç (late) veya mükerrer (duplicate) gelmesi durumunda dahi tutarlı alarm üretebilen, olay zamanı (event-time) tabanlı korelasyon prototipi.

## Korelasyon Kuralı ve Temel Mekanizmalar

- **Kural:** Aynı hesap (`account`) için 5 dakikalık geriye dönük olay zamanı penceresi (`[success_time - 5dk, success_time]`, sınırlar dahil) içinde en az 3 farklı başarısız giriş (`failure`) ardından gelen bir başarılı giriş (`success`) için alarm üretilir.
- **Geç Gelen Olay Toleransı (Watermark):** Akışta görülen en büyük olay zamanı `max_event_time` olarak takip edilir ve `watermark = max_event_time - 2dk` şeklinde hesaplanır. Olay zamanı `watermark`'a eşit veya büyük olan (en fazla 2 dakika geciken, sınır dahil) olaylar kabul edilir; 2 dakikadan daha geç gelen olaylar düşürülür (`late_dropped_events`).
- **Tekilleştirme (Deduplication):** Aynı `event_id` ile tekrar gelen olaylar yalnızca bir kez işlenir; yinelenen kayıtlar `duplicate_events` sayacına yansıtılır.
- **Akış Sonu Değerlendirmesi (EOF Flush):** Başarılı giriş olayları, `watermark` ilgili olay zamanını geçene kadar bekletilir. Akış bittiğinde (`flush()`) bekleyen tüm başarılı giriş olayları değerlendirilir ve gerekli alarmlar üretilir.
- **Sınırlı Bellek (Watermark Tabanlı Budama):** `watermark` ilerledikçe, olay zamanı `watermark - pencere` (`watermark - 5dk`) eşiğinden kesin olarak eski olan (`event_time < watermark - window`) başarısız giriş kayıtları bellekten temizlenir. Tam sınır değerindeki (`event_time == watermark - window`) kayıtlar korunur; böylece olası bir sınır-zamanlı başarılı giriş için alarm doğruluğu bozulmadan bellek kullanımı sınırlı tutulur.

## JSONL Girdi Formatı

Her satır tek bir giriş olayını temsil eden bir JSON nesnesidir (`outcome` değeri `"failure"` veya `"success"` olmalıdır):

```json
{"event_id": "evt-1", "account": "ayse.yilmaz", "event_time": "2026-01-15T10:00:00Z", "outcome": "failure"}
{"event_id": "evt-2", "account": "ayse.yilmaz", "event_time": "2026-01-15T10:00:30Z", "outcome": "failure"}
{"event_id": "evt-3", "account": "ayse.yilmaz", "event_time": "2026-01-15T10:01:00Z", "outcome": "failure"}
{"event_id": "evt-4", "account": "ayse.yilmaz", "event_time": "2026-01-15T10:01:30Z", "outcome": "success"}
```

## Demo Senaryolarını Çalıştırma (Windows PowerShell)

Proje kök dizininde aşağıdaki komutlarla üç demo senaryosunu çalıştırabilirsiniz (üçü de aynı alarmı üretir):

```powershell
python -m src.cli data\demo_in_order.jsonl
python -m src.cli data\demo_success_first.jsonl
python -m src.cli data\demo_duplicate_failure.jsonl
```

JSON formatında çıktı almak için `--json` seçeneğini ekleyebilirsiniz:

```powershell
python -m src.cli data\demo_success_first.jsonl --json
```

## Otomatik Testleri Çalıştırma

Proje yalnızca Python standart kütüphanesini (`unittest`) kullanır:

```powershell
python -m unittest discover -s tests -v
```

## Sınırlı Bellek (Budama) Karşılaştırma Deneyi

Eski (budamasız) sürüm ile yeni (`watermark - window` budamalı) sürümü 12.000 olaylık deterministik bir sentetik akış üzerinde karşılaştırmak, bellek kullanımındaki düşüşü görmek ve üretilen tüm alarmların ile istatistiklerin %100 aynı kaldığını doğrulamak için:

```powershell
python scripts\compare_pruning.py
```

## SQLite Durum Kalıcılığı ve Kaldığı Yerden Devam (Checkpoint / Resume)

CLI, `--state-db` seçeneği verildiğinde korelasyon durumunu (görülen `event_id` kayıtları, aktif başarısız girişler, bekleyen başarılı girişler, watermark/istatistikler, okuma ofseti ve üretilmiş alarmlar) SQLite veritabanına atomik olarak kaydeder. Süreç kesintiye uğrasa dahi aynı `--state-db` ile yeniden başlatıldığında kaldığı yerden devam eder ve eski alarmları tekrar yayınlamaz:

- `--state-db <dosya>`: Kalıcı durumun saklanacağı SQLite veritabanı yolu.
- `--max-events <N>`: Belirtilen sayıda olay işlenip kaydedildikten sonra süreci durdurur (kesinti simülasyonu için).
- `--no-flush`: Dosya/limit sonunda `flush()` çağrısını atlar; bekleyen başarılı girişler veritabanında korunur.

`seed=42` ile üretilen 10.000 olaylık akışta kesintisiz çalışma ile 5.000. olayda kesilip yeni bir süreçte devam eden iki aşamalı çalışmanın birebir aynı 356 benzersiz alarmı (0 tekrar yayın) ürettiğini doğrulamak için:

```powershell
python scripts\verify_resume.py
```
