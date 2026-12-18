# AI istifadəsi (ID 2026201210)

Bu tapşırıqda süni intellekt köməkçisindən (Claude) istifadə etmişəm. Aşağıda harada və necə olduğu yazılıb.

## Kod

- `src/extract.py`, `src/transform.py`, `src/load.py` və `dags/week4_2026201210.py` fayllarını AI ilə birlikdə yazmışam: kodu AI-nin köməyi ilə hazırlamışam, xəta çıxanda və bilmədiyim yerlərdə ondan soruşmuşam.
- Hər fayla baxıb nə etdiyini oxumuşam; müdafiədə izah etməyə hazıram.

## Quraşdırma və xətalar

- Airflow, WSL və terminal əmrləri ilə bağlı xətalar çıxanda AI-dən kömək almışam.
- `curl -i` və `jq` sınağını AI-nin göstərdiyi əmrlərlə etmişəm, nəticələri özüm işlədib gördüm.

## Sənədlər

- `REPORT.md` və `DECISIONS.md`-nin mətnlərini AI təklif edib. Mən onları oxudum, kodumdakı real dəyərlərlə (retry sayı, gecikmə, partisiyalama, `ON CONFLICT`) uyğunluğunu yoxladım və qəbul etdim.
- Hesabatdakı rəqəmlər `logs/pipeline.log`-dan götürülüb.
