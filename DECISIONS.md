# Qərar jurnalı (ID 2026201210)

## Qərar 1: Retry sayı və gecikmə

**Seçim.** `src/extract.py`-də `MAX_RETRIES = 6` (ilk cəhd + 6 təkrar, cəmi 7 cəhd), `TIMEOUT = (3, 10)` saniyə.
- 429: gözləmə = serverin `Retry-After` başlığı + `random.uniform(0, 1)` jitter.
- 503 və şəbəkə xətası: eksponensial backoff `min(30, 1.0 * 2**attempt) * random.uniform(0.5, 1.0)` (jitter ilə).
- 404 kimi digər statuslarda təkrar cəhd edilmir, `ExtractError` atılır (təkrar mənasızdır).
- Airflow səviyyəsində əlavə təhlükəsizlik: `retries=3`, `retry_delay=10s`.

**Niyə.** Mock API-nin xəta ehtimalı bu ID üçün 0.15-dir (1/3-i 429, qalanı 503). 7 cəhdin hamısının uğursuz olma ehtimalı təxminən 0.15^7 ≈ 2·10⁻⁶, yəni praktik olaraq sıfırdır. Xəta ehtimalı artırılsa belə (məsələn 0.5), bir səhifənin 7 cəhdə uğursuz olma ehtimalı təxminən 0.8% olur və Airflow-un `retries=3` qatı onu tutur.

**Rədd edilən alternativ.** Sabit gecikmə (məsələn hər dəfə 2 san) və ya jitter-siz backoff. Səbəb: çoxlu klient eyni anda eyni saniyədə təkrar göndərəndə server yenidən yüklənir (thundering herd); jitter sorğuları zamana yayır. 429-da öz gecikməmi yox, serverin `Retry-After` dəyərini seçdim, çünki server nə qədər gözləmək lazım olduğunu bizdən yaxşı bilir.

## Qərar 2: İdempotentlik üsulu

**Seçim.** Gold cədvəli SQLite-da `PRIMARY KEY (sensor, day)` ilə yaradılır və yükləmə `INSERT ... ON CONFLICT (sensor, day) DO UPDATE SET ...` (upsert) ilə edilir (`src/load.py`). Bronze/silver/gold fayllar da hər gün üçün eyni yola yenidən yazılır.

**Niyə.** Eyni günü 2 dəfə yükləyəndə `count_before=35 count_after=35`, yəni sətir sayı artmır, dəyərlər isə yenilənir (sübut: `screenshots/idempotency_proof.png`). Açar təbii olaraq biznes məntiqinə uyğundur: hər sensor hər gün üçün bir sətir.

**Rədd edilən alternativ.** Sadə `INSERT` və ya "əvvəlcə günü sil, sonra yaz" (DELETE + INSERT). Sadə `INSERT` təkrar işləmədə primary key xətası verir və ya dublikat yaradır. DELETE + INSERT isə iki addımdır: araya xəta düşsə, gün üçün data itir. Upsert atomikdir, tək əmrdir.

## Qərar 3: Partisiyalama

**Seçim.** Datanı gün üzrə qovluqlara bölürəm:
- `bronze/<tarix>/page_<n>.json` (xam cavablar)
- `silver/<tarix>/readings.parquet`
- `gold/<tarix>/gold.parquet`

Airflow-da hər DAG run bir günə (`{{ ds }}`) uyğun gəlir.

**Niyə.** DAG run, API parametri (`date=`) və qovluq eyni vahiddir (gün). Beləliklə hər hansı günü təkbaşına yenidən işlətmək və ya backfill etmək digər günlərə toxunmur. Xəta olsa, yalnız həmin gün təkrar edilir.

**Rədd edilən alternativ.** Bütün datanı tək fayla (və ya sensor üzrə partisiyaya) yazmaq. Tək fayl hər gün yenidən oxunub yazılmalı olardı və paralel run-lar bir-birini pozardı. Sensor üzrə partisiya API-nin təbii bölgüsünə (tarix) uyğun gəlmirdi, çünki API tarix üzrə cavab verir və hər günün bütün sensorları bir yerdə gəlir.
