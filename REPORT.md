# Həftə 4 hesabatı: etibarsız API-dən idempotent pipeline

Tələbə ID: 2026201210 · Şəhər: Şamaxı · Sensor sayı: 5 (S26-1 ... S26-5)

Bütün rəqəmlər `logs/pipeline.log` faylından götürülüb (138 sətir).

## API və retry statistikası

| Göstərici | Dəyər |
|---|---|
| Cəmi sorğu | 88 |
| 429 (Too Many Requests) | 4 |
| 503 (Service Unavailable) | 7 |
| Təkrar cəhd | 11 |
| Ən uzun gözləmə | 2.56 san |

Yoxlama: 11 extract run-ı × 7 səhifə = 77 uğurlu sorğu, üstəgəl 11 xətalı sorğu = 88.

Qeyd: 11-03 logda 4 dəfə, 11-04 isə 2 dəfə extract olunub (test və təkrar backfill run-ları). Ona görə cəmi rəqəmlər bütün bu run-ları əhatə edir. Hər gün ayrıca bir dəfə işlədilsə, 7 gün × 7 səhifə = 49 uğurlu sorğu olardı.

## Gold nəticəsi: PM2.5 həddi

PM2.5 > 35 olan saatların sayına görə həddi ən çox aşan: **S26-4, 2026-11-05, 11 saat** (maksimum 50.4).

Növbəti yerlər: S26-3 (2026-11-02, 9 saat), S26-5 (2026-11-02, 8 saat).

Maksimum PM2.5 dəyərinə görə ən yüksək: S26-5, 2026-11-03, 65.8.

## İdempotentlik

Eyni gün (2026-11-03) iki dəfə yükləndi. `count_before=35 count_after=35`, `COUNT(*)` dəyişmədi (7 gün × 5 sensor = 35). Ekran görüntüsü: `screenshots/idempotency_proof.png`.

## Airflow

DAG: `week4_2026201210`. 2026-11-01 – 2026-11-07 üçün backfill edildi, 7 run uğurludur. Ekran görüntüləri: `airflow_runs.png`, `airflow_graph.png`, `airflow_task_log.png`.

## Sınaqdan keçirilən alətlər

- **curl -i:** `curl -i` ilə cavabın status sətrini və başlıqlarını gördüm. Sorğulardan biri birbaşa 503 qaytardı və bu cavabda `Retry-After` başlığı yox idi, yəni gözləmə müddətini yalnız 429-da serverdən oxumaq olar, 503-də backoff özüm hesablamalıyam.
- **jq:** `curl -s ... | jq '.items[0]'` ilə Python yazmadan bir oxunuşun quruluşunu (`sensor`, `city`, `ts`, `temp_c`, `pm25`) bir əmrlə gördüm və transform üçün lazım olan sahələri tez təsdiqlədim.

## API-nin kəşfi

- Bir günün datası 120 oxunuşdur (5 sensor × 24 saat). `per_page=20` ilə bu 6 dolu səhifədir; 7-ci səhifə boş gəlir və extract generatoru məhz ona görə dayanır, buna görə hər run 7 sorğu göndərir.
- Gördüyüm status kodları: 200 (uğurlu), 429 (Retry-After başlığı ilə) və 503 (başlıqsız).
