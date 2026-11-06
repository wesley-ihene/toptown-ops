# Phase 3 labour-hours historical backfill

Run on 2026-11-07 for the 2026-11-06 CEO board baseline. Rebuilt all 175 existing branch-day analytics files dated 2026-09-11 through 2026-10-15, inclusive, using `python3 -m analytics.phase3 --branch BRANCH --date DATE --overwrite` for each active branch and date. These generated files are ignored by Git. The pre-backfill files were saved at `/tmp/phase3-pre-backfill-2026-11-07.tar.gz` before the loop.

| Scope | 6 Nov value | Median before | Median after | State after |
| --- | ---: | ---: | ---: | --- |
| Enterprise | K22.8608/hour | K76.2313/hour | K24.7974/hour | healthy |
| Bena Road | unavailable | K156.5625/hour | K18.6378/hour | unavailable |
| Lae 5th Street | K27.8947/hour | K333.8235/hour | K26.6206/hour | healthy |
| Lae Malaita | K17.2894/hour | K395.7059/hour | K20.8379/hour | breach |
| Luvalave | K8.3922/hour | K101.9727/hour | K13.4332/hour | breach |
| Waigani | K34.1944/hour | K38.1244/hour | K39.2506/hour | healthy |

The enterprise breach cleared. Lae Malaita and Luvalave still breach their own refreshed baselines. Rebuilt files use attendance `present_count × 8.5` hours when the attendance source exists; missing attendance leaves labour hours unavailable.
