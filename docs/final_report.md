# Spark 기반 소매 판매 수요 예측 · 최종 연구 보고서

## 1. 연구 배경 및 목적

소매 판매 이력은 상품과 매장별로 희소하고, 공통 달력과 외부 지표는 서로 다른 지역·시간 단위로 제공된다. 이 프로젝트는 Apache Spark에서 Walmart M5 판매를 일 단위로 정규화하고, 단일 기준일에서 향후 28일의 판매량을 예측했다. 예측 오차 비교와 Spark 처리 성능 측정을 독립된 실험으로 수행했다.

## 2. 연구 질문

1. 판매 이력과 달력으로 예측할 때, 기준일에 사용할 수 있는 기상·경제·유가를 각각 또는 함께 넣으면 오차가 어떻게 달라지는가?
2. 모델 차이는 지역·상품 카테고리·예측 주차에 따라 어떻게 달라지는가?
3. 같은 논리 연산에서 저장 형식, 조인, 셔플 파티션 수, 캐시, 입력 규모, 로컬 스레드 수가 실행 시간과 자원 사용량에 어떤 차이를 만드는가?

## 3. 데이터 출처 및 규모

| 출처 | 내용 및 실제 규모 |
| --- | --- |
| Walmart M5 | 3개 주, 매장 10개, 상품 3,049개, 매장×상품 30,490개 시계열. 판매일 1,941일(2011-01-29~2016-05-22), 전체 Long ETL 59,181,090행. 달력 1,969행, 주별 가격 6,841,121행. |
| Open-Meteo / Copernicus | 주별 대표 도시 3곳씩 총 9곳. ERA5-Land 평균·최고기온과 ERA5 강수량을 도시와 현지 날짜로 결합했다. 도시·일 21,006행을 주·일 7,002행으로 집계했다. |
| FRED/ALFRED | CAUR·TXUR·WIUR와 미국 CPI(CPIAUCSL)의 빈티지 구간 1,540행. |
| EIA WPSR | PADD 2·3·5 일반 휘발유 주간 가격. 공식 보고서 251개에서 증빙 버전 9,036행을 보존했다. |

전체 ETL과 모델 실험의 분석 단위가 다르다. 모델은 전체 시계열의 **10%인 3,049개**를 고정해 기준일×시계열×리드타임을 구성했다. 최종 학습은 **5,805,296행**(68×3,049×28), 최종 시험은 **모델별 85,372행**(3,049×28)이다. [M5 원본 감사](data_audit_m5.md) · [외부 데이터 통합](external_data_integration.md)

## 4. 전체 Spark 처리 파이프라인

```text
M5 Wide CSV → 명시 스키마 → Wide Parquet → 일자 블록을 펼친 Long 판매
    → 달력·주별 상품 가격 Left Join → 전체 이력 Parquet
외부 원본 → 주별 일 기상·경제 빈티지·유가 증빙 → 기준일·주별 스냅샷
이력 + 스냅샷 → 과거 창·달력 특징 → 1~28일 리드타임 → 특징/레이블 분리
    → 시간순 검증 → 설정 동결 → 재학습 → 예측 저장 및 검증 → 시험 레이블 개방
별도 실험: 고정 이력·차원 → Spark 조건별 반복 측정 → 집계 결과 대조
```

기상·경제·유가는 작은 차원으로 관리해 기준일·주 키로 연결했다. 최종 모델과 벤치마크의 원시 산출물은 로컬의 별도 경로에 보존했다.

## 5. Wide-to-Long ETL 및 데이터 품질 검증

`d_1…d_1941` 판매 컬럼을 256개씩 나눠 `posexplode`로 펼쳤다. 달력은 `d`, 가격은 `store_id, item_id, wm_yr_wk`로 연결했다. 본 이력은 비디렉터리 파티션 Parquet 12파일, 405,147,322바이트였다. 전체 조인 전후 판매 합은 66,927,173개였고 0 판매 40,241,819행을 보존했다. 달력 미매칭은 0건이었다. 가격 미매칭 12,299,413행의 판매량은 모두 0이었으며 가격 null을 보존했다. 이 관계만으로 품절이나 출시 여부는 판별할 수 없다. 고유 키, 날짜 범위, 판매량과 재로딩 후 체크섬을 대조했다. [전체 ETL 실측](etl_full_scale.md)

## 6. 외부 데이터 통합 및 Point-in-Time 정책

- 기상은 주마다 대표 도시 3곳의 변수를 같은 가중치로 평균했다. 현지 날짜가 기준일 이하인 재분석 관측만 사용했다. 당시 사용할 수 있었던 과거 기상 빈티지는 검증되지 않았다.
- 경제지표는 기준일 전날을 ALFRED의 양끝 포함 빈티지 구간에 대입해 유효한 최신 관측월을 선택했다. 확인할 수 없는 당일 발표 시각으로 인한 누출을 피하기 위해 당일 발표는 제외했다. 경제값과 경과일은 기준일에서 계산해 28개 리드타임에 동일하게 제공했다.
- 유가는 CA=PADD 5, TX=PADD 3, WI=PADD 2다. 기준일 이하의 관측 중 WPSR 발행일이 기준일보다 이른 증빙을 사용했다. 발행일은 해당 시점까지 공개됐다는 증빙이며 최초 공개일은 미확인이다. PADD별 334주 중 262주에 증빙이 있었다. 초기 미확인 값은 결측으로 보존했고 학습 입력에서는 값·경과일에 `-1`과 결측 플래그를 사용했다. [기상·경제·유가 정책과 가용성 표](external_data_integration.md)

## 7. 미래 정보 누출 방지

판매·기상 창의 끝은 예측 기준일이며, 미래의 대상 날짜에서는 요일·월 같은 사전 결정 달력과 리드타임만 계산했다. 경제·유가는 공개일과 빈티지로 제한했다. 상품 가격, 가격 파생값과 가격 결측 여부는 당시의 가용성이 입증되지 않아 모든 모델에서 제외했다. 시간상 공개가 확인되지 않은 행사·공휴일·SNAP도 모델 입력에서 제외했다. 범주 인코더는 학습 분할에만 적합했다.

최종 실험은 모델 설정과 표본을 동결하고 학습·예측 파일을 먼저 저장했다. 그 후 파일 체크섬을 대조한 뒤 시험 레이블을 열었다. 모델 A~E와 기준선 모두 같은 85,372개 시험 키를 사용했다. [설정 동결 및 레이블 개방 기록](final_evaluation.md)

## 8. Feature Engineering

공통 키는 `origin_date, store_id, item_id, horizon`이다. 판매 특징은 기준일 판매, 1·7·14·28일 Lag, 7·14·28일 평균, 7·28일 모집단 표준편차·합계, 28일 0 판매 비율을 포함한다. 상품 ID는 키로 보존했고 모델 벡터에는 부서·카테고리·매장·주 범주를 넣었다. 대상일 달력은 요일·월·연중 일자·주말·계절, 리드타임은 1~28이다.

기상은 기준일의 평균·최고기온·강수와 7·28일 이동 통계, 경제는 주 실업률·전국 CPI와 각 관측월 경과일, 유가는 수치·결측 플래그·관측 및 공개 경과일이다. 벡터 입력의 완전한 목록과 날짜 경계는 특징 구현에 정리했다. [특징 정의](feature_engineering.md) · [허용 목록](../configs/m5_features.json)

## 9. Seasonal Naive 및 GBT 모델 A~E

Seasonal Naive는 기준일까지 마지막 7일 판매를 네 번 반복한다. GBT는 리드타임을 입력받는 28일 직접 예측 모델이다. 공통 설정은 반복 20, 깊이 4, stepSize 0.1, subsamplingRate 1.0, maxBins 32, seed 42다. 음수 예측은 0으로 제한했고 정수 반올림은 적용하지 않았다.

| 모델 | 입력 | 실제 벡터 차원 |
| --- | --- | ---: |
| A | 판매 이력, 정적 범주, 달력, 리드타임 | 23 |
| B | A + 기상 | 34 |
| C | A + 경제 | 27 |
| D | A + 유가 | 27 |
| E | A + 기상·경제·유가 | 42 |

## 10. Chronological Split 및 Rolling-Origin 검증

| 단계 | 기준일 | 28일 평가 구간 |
| --- | --- | --- |
| 추가 검증 1 | 2015-09-27 | 2015-09-28~2015-10-25 |
| 추가 검증 2 | 2015-12-27 | 2015-12-28~2016-01-24 |
| 주 검증·선정 | 2016-03-27 | 2016-03-28~2016-04-24 |
| 최종 시험 | 2016-04-24 | 2016-04-25~2016-05-22 |

300개 파일럿의 주 검증으로 4개 조합 가운데 평균 WAPE가 가장 낮은 공통 설정을 골랐다(79.0194%). 그 설정을 앞선 두 기준일에도 소급 적용했으므로 시간에 따른 성능의 **후향적 비교**다. 각 fold의 학습 레이블은 그 fold의 기준일 이하다. 10% 세 fold 통합 WAPE는 Seasonal Naive 93.0359%, A 79.6010%, B 79.6571%, C 79.4328%, D 79.5433%, E 79.4874%였다. C는 10% fold 3개 중 2개에서 A를 앞섰고, 300개 표본의 통합에서는 A가 C를 앞섰다. 유가 민감도에서 증빙이 있는 58개의 학습 기준일로 제한하자 64개를 쓴 주 검증보다 모든 모델의 WAPE가 0.38~0.49%p 높았다. 원점 선택이 기간 구성도 바뀌므로 이 비교에서 결측 처리의 효과만 분리할 수 없다.

최종 재학습은 기존 64개에 2016-03-06·13·20·27을 더해 68개 원점을 사용했다. 학습 레이블은 2016-04-24에 종료했다. [모델 검증과 민감도](model_validation.md)

## 11. 최종 시험 결과

MAE는 절대 오차의 평균, RMSE는 제곱오차 평균의 제곱근이다. WAPE는 절대 오차 합을 실제 판매량 합으로 나눈 백분율이며 실제 판매 합이 0이면 정의되지 않는다. 상대 감소율은 `(비교 WAPE − C의 WAPE) / 비교 WAPE × 100`, %p 감소폭은 두 WAPE의 차이다.

| 모델 | 특징 | MAE | RMSE | WAPE (%) |
| --- | --- | --- | --- | --- |
| SeasonalNaive | 마지막 7일 반복 | 1.2232 | 2.7082 | 87.1688 |
| A | 공통 | 1.0582 | 2.2854 | 75.4100 |
| B | A + 기상 | 1.0574 | 2.2839 | 75.3528 |
| C | A + 경제 | 1.0555 | 2.2732 | 75.2162 |
| D | A + 유가 | 1.0562 | 2.2767 | 75.2654 |
| E | A + 전체 외부 변수 | 1.0570 | 2.2804 | 75.3214 |

**C의 WAPE는 Seasonal Naive보다 상대 13.7120% 낮았다.** 공통 GBT인 A와 비교하면 **상대 0.2571%, 절대 0.1938%p** 낮았다. 기준선 비교에는 알고리즘과 공통 입력의 변경이 함께 들어간다. 경제 특징을 추가한 A–C 비교는 관찰된 오차 차이다. 모든 모델은 실제 총판매 119,802개를 과소예측했다. 이 결과의 원본 집계는 로컬 `data/processed/task053_final/evaluate/test_metrics.json`과 `data/processed/task053_final/final_summary.json`에 있다. [최종 평가 실측](final_evaluation.md)

## 12. 지역별·카테고리별·예측 주차별 분석

각 그룹의 WAPE는 그룹 절대 오차 합을 그룹 실제 판매량 합으로 나눴다. 아래 값의 단위는 %다.

| 그룹 | SeasonalNaive | A | B | C | D | E |
| --- | --- | --- | --- | --- | --- | --- |
| CA | 91.5253 | 78.0066 | 77.8555 | 77.9300 | 77.6662 | 77.9636 |
| TX | 80.0123 | 70.4798 | 70.4055 | 70.0947 | 70.4606 | 70.2921 |
| WI | 88.3372 | 76.7898 | 76.8833 | 76.6261 | 76.7942 | 76.7382 |
| FOODS | 79.4925 | 68.9236 | 68.8766 | 68.6771 | 68.7456 | 68.9043 |
| HOBBIES | 112.3491 | 99.6192 | 99.2445 | 99.2427 | 99.3414 | 99.2062 |
| HOUSEHOLD | 96.2119 | 81.5940 | 81.6657 | 81.6387 | 81.6090 | 81.4716 |
| 1주차 | 87.5840 | 74.4367 | 74.4648 | 74.3267 | 74.2883 | 74.4035 |
| 2주차 | 86.6656 | 74.7012 | 74.5638 | 74.3889 | 74.5315 | 74.5356 |
| 3주차 | 85.7526 | 75.6059 | 75.5533 | 75.3985 | 75.4867 | 75.4889 |
| 4주차 | 88.8021 | 76.9013 | 76.8382 | 76.7625 | 76.7592 | 76.8684 |

C는 전체, TX·WI, FOODS와 2·3주차에서 가장 낮은 오차를 기록했다. CA와 1·4주차는 D, HOBBIES와 HOUSEHOLD는 E가 가장 낮았다. C의 HOUSEHOLD 오차는 A보다 약간 높았고, C의 주차별 WAPE는 74.3267%에서 76.7625%로 높아졌다. 단일 시험 기간 안의 관찰이며 주차별 판매량 분포와 총량이 오차 크기에 영향을 줄 수 있다. [그룹별 전체 평가](final_evaluation.md)

## 13. 특징 중요도 분석

Spark MLlib의 GBT 분할 중요도를 특징 그룹별로 합산한 비율(%)이다.

| 모델 | 판매 | 달력 | 범주 | 기상 | 경제 | 유가 | 리드타임 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | 77.14 | 11.62 | 11.17 | 0.00 | 0.00 | 0.00 | 0.06 |
| B | 75.40 | 10.54 | 10.86 | 3.21 | 0.00 | 0.00 | 0.00 |
| C | 74.63 | 10.48 | 10.84 | 0.00 | 4.02 | 0.00 | 0.03 |
| D | 75.72 | 11.68 | 10.89 | 0.00 | 0.00 | 1.62 | 0.10 |
| E | 73.93 | 9.24 | 10.40 | 2.64 | 3.32 | 0.44 | 0.03 |

`sales_mean_28`은 A~E 모두 최상위 특징이었다(C 34.75%). C의 경제 특징 중요도 합은 4.02%다. 중요도는 해당 학습 모델의 내부 분할 기여를 나타낸다. 상관된 특징 사이에 중요도가 분산될 수 있고 외부 변수의 독립적 기여나 인과효과는 식별할 수 없다. 원본은 로컬 `data/processed/task053_final/fit/importance.json`에 있다.

## 14. Spark 성능 벤치마크

WSL2 Ubuntu 24.04.4, Core i9-14900HX, 논리 CPU 32개, WSL 메모리 한도 24GB, Java 11, Python 3.12.3, PySpark 3.5.9에서 실행했다. 기본값은 `local[8]` / driver 12g / 셔플 64 / AQE 활성화였다. 조인과 셔플 파티션 비교에서는 양쪽 모두 AQE를 껐고 조인에서는 자동 Broadcast를 껐다. 23개 조건을 각각 **3회, 총 69회** 유효 측정했다. 별도 워밍업·안전 점검은 33회였다. 실행 순서는 seed 42로 교차했고 SparkSession 시작과 워밍업은 본 측정에서 분리했다. 조건별 입력과 정수 집계 결과를 대조했고 스왑·메모리/디스크 스필·실패 태스크는 모두 0이었다.

| 실험 | 조건 | 유효 반복 | 중앙값 (초) | Speedup | Shuffle Read (MiB) | Shuffle Write (MiB) |
| --- | --- | --- | --- | --- | --- | --- |
| A | full-csv | 3 | 19.499 | 1.00× | 0.020 | 0.020 |
| A | full-parquet | 3 | 7.320 | 2.66× | 0.015 | 0.015 |
| A | projection-csv | 3 | 7.913 | 1.00× | 0.013 | 0.013 |
| A | projection-parquet | 3 | 0.976 | 8.10× | 0.010 | 0.010 |
| A | filtered-csv | 3 | 8.622 | 1.00× | 0.003 | 0.003 |
| A | filtered-parquet | 3 | 0.306 | 28.19× | 0.003 | 0.003 |
| B | SortMergeJoin | 3 | 8.108 | 1.00× | 575.330 | 575.330 |
| B | BroadcastHashJoin | 3 | 4.688 | 1.73× | 0.011 | 0.011 |
| C | 4 | 3 | 1.797 | 1.03× | 9.683 | 9.683 |
| C | 8 | 3 | 1.771 | 1.04× | 10.086 | 10.086 |
| C | 16 | 3 | 1.810 | 1.02× | 10.576 | 10.576 |
| C | 32 | 3 | 1.784 | 1.04× | 11.231 | 11.231 |
| C | 64 | 3 | 1.850 | 1.00× | 12.036 | 12.036 |
| C | 96 | 3 | 1.871 | 0.99× | 12.491 | 12.491 |
| D | uncached | 3 | 4.610 | 1.00× | 30.060 | 30.060 |
| D | persist | 3 | 7.794 | 0.59× | 30.060 | 30.060 |
| E | 10 | 3 | 0.793 | 1.00× | 3.565 | 3.565 |
| E | 50 | 3 | 1.499 | 0.53× | 7.515 | 7.515 |
| E | 100 | 3 | 2.447 | 0.32× | 12.036 | 12.036 |
| F | 1 | 3 | 5.988 | 1.00× | 1.944 | 1.944 |
| F | 4 | 3 | 2.323 | 2.58× | 3.856 | 3.856 |
| F | 8 | 3 | 1.679 | 3.57× | 7.515 | 7.515 |
| F | 16 | 3 | 1.666 | 3.59× | 7.515 | 7.515 |

Speedup은 각 기준 중앙값을 해당 조건 중앙값으로 나눈 값이다. A의 기준은 같은 작업의 CSV, B는 SortMergeJoin, C는 64개, D는 캐시 미사용, E는 10%, F는 `local[1]`이다. E의 속도비는 같은 작업의 크기별 시간 비율이므로 처리량과 함께 읽는다. Shuffle 열은 Spark 세션 이벤트의 읽기·쓰기 바이트 중앙값이다.

- **A · 저장 형식.** 8컬럼으로 동일하게 투영·정렬해 12파일씩 저장했다. CSV는 비압축 3,251,368,384바이트, Snappy Parquet는 215,816,300바이트다. 필터는 CA·2015년 1분기, 논리 집계 입력은 두 형식 모두 1,097,640행이다. 전체 스캔과 열 투영, 필터의 물리 계획 및 실제 읽기 바이트를 대조했다. 압축 선택도 차이에 반영됐다.
- **B · 조인.** 같은 달력 1,969행을 `d`로 왼쪽 조인했다. 결과 행 59,181,090개, 판매합 66,927,173, 달력 결측 0건이었다. 실제 계획에 지정한 전략이 나타났다. BroadcastExchange 런타임 관계 크기 중앙값은 33,619,952바이트였다.
- **C · 셔플.** 날짜·매장·카테고리 집계에 실제 Exchange가 있었고 4·8개 조건은 10% 안전 점검 뒤 전체 규모에서 시행했다. 8개 최저 중앙값과 96개 최고 중앙값의 차이는 약 0.10초였다. 이 집계에서의 관찰이므로 ETL의 조인·저장에 같은 값을 최적값으로 적용할 근거는 없다.
- **D · 캐시.** 50% 이력 집계 4회에 MEMORY_AND_DISK_DESER를 사용했다. 최초 캐시를 채우는 action은 4.314초, 이후 3회 합 중앙값은 캐시 3.586초·미사용 3.466초였다. 이 작업에서는 구축 비용도 회수되지 않았다. 캐시 메모리 중앙값은 68,702,312바이트, 디스크 0바이트였다.
- **E · 입력 규모.** 같은 집계를 5,918,109·29,590,545·59,181,090행에 적용했다. 10% 대비 100%는 입력 10배, 중앙값 시간 약 3.09배였다. 입력 파일은 각각 4·8·12개여서 파일 배치와 스캔 병렬성의 영향이 함께 들어간다.
- **F · 스레드.** 50% 이력에 별도 JVM을 사용해 스레드만 변경했다. `local[4/8/16]`은 각각 2.58×/3.57×/3.59×, 설정 스레드 기준 효율은 64.45%/44.58%/22.47%였다.

실제 실험은 동일 WSL2 호스트의 로컬 병렬 실행이다. OS 파일 캐시는 강제로 비우지 않았고 입력 파일 수·배치, 압축, 하드웨어 및 워밍 상태에 따라 결과가 달라질 수 있다. Spark 태스크의 I/O는 OS 물리 디스크 I/O를 직접 측정한 값이 아니다. 집계와 반복 상세는 로컬 `data/processed/task06_benchmark/{summary,runs}.json`에 보존했다. Demo의 합성 입력 8,370행 단회 미니 벤치마크는 위 69회 집계에 포함되지 않았다. [실측·계획·자원 지표](spark_benchmark.md)

## 15. 연구 한계 및 향후 연구 방향

- 59,181,090행 전체 ETL과 3,049개 시계열 표본 학습은 분석 범위가 다르다. 최종 시험은 단일 28일 기간이다. 작은 WAPE 차이의 통계적 유의성과 외부 변수의 인과관계는 미검증이다. 앞선 Rolling-Origin fold에도 2016-03-27에서 고른 설정을 적용했으므로 시간상 완전히 독립적인 하이퍼파라미터 검증으로 해석할 수 없다. 다기간 외부 검증, 기준일별 독립 선정, 시계열·기간을 함께 보존한 불확실성 분석이 후속 과제다.
- 기상은 매장별 좌표 대신 주 대표 도시 평균을 사용했다. 후향적 재분석과 당시 공개 기상 자료 사이에는 가용성 차이가 있다. 경제 변수는 전날까지 유효한 빈티지 정책으로 제한해 같은 날 공개값을 활용하지 못할 수 있다. 유가는 보고서 증빙이 부족한 일부 주에 결측을 유지했다. 가격 및 파생 특징은 당시 사전 공지의 증빙이 부족해 제외했다.
- 관측 판매량은 실제 수요의 대리 지표다. 재고·품절·미출시로 인한 미충족 수요를 구분할 자료가 없다.
- 성능은 단일 WSL2 호스트, OS 캐시 상태와 입력 파일의 배치에 조건부다. 압축 Parquet과 비압축 CSV를 비교했으므로 저장 구조와 압축 비용의 효과가 함께 나타난다. 다른 스토리지 및 클러스터로 확대할 경우 같은 비용 계측을 다시 검증해야 한다.

## 16. 재현 방법 및 Demo

합성 데이터로 실행하려면 Python 3.12, JDK 11과 `requirements.txt`에 고정된 PySpark 3.5.9 환경을 준비하고 프로젝트 루트에서 `python -m scripts.run_demo`를 실행한다. 원본이나 자격 증명 없이 실행되며 WSL2의 루프백 전용 환경에서 기본 실행 74.22초를 확인했다. Windows 네이티브는 미검증이다. [설치·실행·산출물](demo.md)

### 새 체크아웃 준비와 선행 산출물

프로젝트 루트를 작업 디렉터리로 사용한다. 연구 실행은 WSL2 환경에서 기록했으며 Python 3.12, JDK 11, `requirements.txt`의 PySpark 3.5.9 및 작업·출력용 디스크가 필요하다. 가상환경 준비와 의존성 설치 방법은 Demo 문서의 Linux/WSL 절을 따른다. Git clone에는 허가가 필요한 원본과 로컬 실험 산출물이 포함되지 않는다. 각 출처의 이용 조건에 따라 M5 CSV는 `data/raw/m5/`에, 기상·경제·유가와 WPSR 증빙은 외부 데이터 정규화가 읽는 `data/raw/`의 해당 하위 경로에 준비한다. 같은 스냅샷은 원본 감사의 파일 및 체크섬과 대조한다. 아래 명령은 경로가 비어 있는 재현용 체크아웃 기준이다. [Linux/WSL 환경 준비](demo.md#linux--wsl) · [M5 파일 및 스키마](data_audit_m5.md) · [기상 준비](data_audit_weather.md) · [경제 준비](data_audit_economics.md) · [유가 준비](data_audit_fuel.md) · [WPSR 및 외부 차원 명령](external_data_integration.md#구현-및-재현)

```bash
export SPARK_LOCAL_IP=127.0.0.1
python -m scripts.run_m5_etl_sample --output data/interim/m5_etl_sample_task031_final
python -m scripts.run_m5_etl --scale 100 --work data/interim/task032_c --output data/processed/m5_history_task032 --shuffle 96 --output-partitions 12
python -m scripts.run_external_data --output data/processed/task033_external
python -m scripts.run_m5_features --stage B --output data/processed/task04_stage_b
python -m scripts.run_m5_model_pilot --stage B --output data/processed/task051_stage_b
python -m scripts.run_m5_validation_features --series 3049 --validation-origin 2016-03-27 --shuffle 64 --files 32 --output data/processed/task052_features_d
```

`task052_features_d`의 생성기는 300개 초기 표본, 전체 M5 이력, 외부 차원 및 검증 설정을 사용한다. Stage D에서 3,049개 키의 `sample/`, 정렬된 `sample_csv/part-*.csv` 한 파일, `features/`, `labels/`, `feature_summary.json`을 쓴다. 최종 평가의 `freeze`는 해당 요약의 학습 기준일 64개와 CSV 키를 확인하고 Parquet 파일 해시를 기록한다. Stage B 특징과 초기 파일럿은 후보 비교 및 최종 평가의 파일럿 비교 출처다. [검증 설정](../configs/m5_model_validation.json) · [소표본 ETL](etl_implementation.md) · [전체 ETL](etl_full_scale.md#구현과-실행) · [특징 및 Stage B](feature_engineering.md#실제-실행과-검증) · [파일럿](model_pilot.md)

### 검증 결과 생성과 통합 JSON 조립

후보 1~4를 먼저 검증하고 `candidates` 집계로 선택 결과를 생성한다. 보존된 결과에서는 후보 4가 선택됐다. 아래 Stage D 명령의 후보 인자는 이 검증 결과를 사용한 기록이다.

```bash
for candidate in 1 2 3 4; do
  python -m scripts.run_m5_model_pilot --stage B --candidate "$candidate" --output "data/processed/task052_candidate_$candidate" || break
done
python -m scripts.summarize_m5_validation candidates --output data/processed/task052_candidate_selection.json data/processed/task052_candidate_{1,2,3,4}/pilot_summary.json
python -m scripts.run_m5_model_pilot --stage D --series 3049 --validation-origin 2016-03-27 --source data/processed/task052_features_d --candidate 4 --origins 64 --models ABCDE --partitions 32 --shuffle 64 --output data/processed/task052_models_d
```

기존 비교 묶음에는 아래 추가 실행이 들어간다. Stage C는 `run_m5_validation_features`로 1,525개 시계열, 주 검증일, 셔플 32·파일 16을 사용한다. `run_m5_model_pilot`은 Stage C에서 후보 2와 4 각각 `--origins 64 --models AE --partitions 16 --shuffle 32`를 사용했다. Stage D 유가 민감도는 위 Stage D 명령과 같은 특징에서 `--origins 58 --fuel-common --output data/processed/task052_models_d_fuel`을 적용한다.

| 추가 fold 태그 | 검증 기준일 | 시계열 | 학습 원점 수 | 특징 셔플 / 파일 | 모델 Stage / 파티션 |
| --- | --- | ---: | ---: | --- | --- |
| b_0927 | 2015-09-27 | 300 | 57 | 32 / 8 | B / 8 |
| b_1227 | 2015-12-27 | 300 | 61 | 32 / 8 | B / 8 |
| d_0927 | 2015-09-27 | 3,049 | 57 | 64 / 32 | D / 32 |
| d_1227 | 2015-12-27 | 3,049 | 61 | 64 / 32 | D / 32 |

각 fold에서 같은 특징 CLI로 `task052_features_<태그>`를 생성한 다음, 파일럿 CLI에 해당 특징 경로를 `--source`로, 표의 학습 원점을 `--origins`로 전달하고 `--candidate 4 --models ABCDE`로 `task052_models_<태그>`를 생성한다. 파일럿에서는 특징 생성과 같은 `--validation-origin`, `--series`, `--shuffle`을 사용했다. `folds`는 두 추가 검증의 요약에 주 검증 요약을 합친다.

```bash
python -m scripts.summarize_m5_validation folds --output data/processed/task052_folds_b.json data/processed/task052_models_b_0927/pilot_summary.json data/processed/task052_models_b_1227/pilot_summary.json data/processed/task052_candidate_4/pilot_summary.json
python -m scripts.summarize_m5_validation folds --output data/processed/task052_folds_d.json data/processed/task052_models_d_0927/pilot_summary.json data/processed/task052_models_d_1227/pilot_summary.json data/processed/task052_models_d/pilot_summary.json
python -m scripts.summarize_m5_validation expansion_gate --output data/processed/task052_expansion_gate.json data/processed/task052_features_d/feature_summary.json data/processed/task052_models_d/pilot_summary.json
```

저장소 CLI는 후보·fold·확대 판단 JSON을 각각 자동 생성한다. 이 파일들을 합친 `task052_validation_summary.json`의 생성 진입점은 저장소에 없다. 기존 승인본을 해당 로컬 경로에 복원하거나 아래 구조에 따라 **수동으로 조립**한다. 각 항목에는 파일 경로 문자열 대신 그 파일에서 읽은 JSON 객체를 넣는다.

| 통합 JSON 키 | 값 |
| --- | --- |
| `candidates` | `task052_candidate_selection.json` 객체 전체 |
| `feature_runs` | 태그 `b_0927, b_1227, c, d, d_0927, d_1227`별 `task052_features_<태그>/feature_summary.json` |
| `model_runs` | 태그 `b_0927, b_1227, c_initial, c_selected, d, d_0927, d_1227, d_fuel`별 `task052_models_<태그>/pilot_summary.json` |
| `rolling_summary` | `b`에 `task052_folds_b.json`, `d`에 `task052_folds_d.json` |
| `expansion_gate` | `task052_expansion_gate.json` 객체 전체 |
| `test` | 당시 테스트 로그의 `count`와 `seconds`를 담은 기록용 객체 |

`freeze`는 `candidates.selected`가 문자열 `"4"`인지, `model_runs.d.config.gbt`가 최종 설정과 일치하는지를 검사한다. `evaluate`는 `model_runs`의 `c_initial, c_selected, d, d_fuel`과 `rolling_summary.b/d` 및 별도 `task051_stage_b/pilot_summary.json`으로 검증 비교표를 만든다. 최종 출력 경로만 바꿔도 이러한 입력 경로는 그대로다. [최종 평가 설정](../configs/m5_final_evaluation.json)

### 최종 평가와 벤치마크

완성된 선행 산출물을 확인한 뒤 `scripts.run_m5_final`을 `freeze → prepare → fit → predict → evaluate` 순으로 실행한다. 별도 벤치마크는 10%, 50%, 100%의 이력뿐 아니라 해당 Wide 스테이징과 보호 대상 최종 예측 디렉터리를 읽는다. 기존 경로를 보존하는 재현에서는 해당 설정이 가리키는 입력 이름을 확인하고 벤치마크의 신규 출력 디렉터리를 지정한다. [최종 평가 실행](final_evaluation.md#재현-및-안전-기준) · [벤치마크 및 실행 명령](spark_benchmark.md#재현) · [10·50·100% ETL](etl_full_scale.md#구현과-실행) · [벤치마크 입력 설정](../configs/m5_spark_benchmark.json)

Task 07-1에서는 저장소의 코드·CLI와 기존 산출물의 일치만 검증했다. 새 체크아웃에서의 전체 연구 재현은 미검증이다.

## 17. 결론 및 참고 자료

이 표본과 기간에서 C가 가장 낮은 최종 시험 WAPE를 냈다. Seasonal Naive에서 GBT로 바꾼 비교와 GBT 공통 모델에 외부 변수를 추가한 비교는 개선의 크기가 달랐다. 처리 실험에서는 같은 논리 집계에 Parquet의 열 투영·필터 푸시다운과 작은 달력 차원 Broadcast가 큰 시간 차이를 보였다. 셔플 수의 차이는 작았고, 이번 캐시 실험에서는 재사용만으로 비용을 회수하지 못했다.

별도 CSV·JSON 재배포 파일은 만들지 않았다. 아래 자료의 이용 조건을 확인하고 문서에는 검토용 프로젝트 생성 집계와 출처를 남겼다. Kaggle 웹 대회 규칙은 약관 본문이 이번 열람에서 표시되지 않아 기존 공식 CLI 감사 기록과 대조했다. 제3자 원본 또는 행 수준 산출물의 재배포 허가는 확인되지 않았다. 기상 API의 CC BY 4.0 출처·변경 표시, FRED 개별 시리즈 권리 조건, EIA 공개 자료의 출처·발행일 및 제3자 예외를 구분한다. [M5 CLI 감사](data_audit_m5.md#출처와-이용-조건) · [Open-Meteo 라이선스](https://open-meteo.com/en/licence) · [FRED 이용 조건](https://fred.stlouisfed.org/legal/) · [EIA 재사용 조건](https://www.eia.gov/about/copyrights_reuse.php)

- M5 대회와 방법론. [Kaggle M5 Forecasting – Accuracy](https://www.kaggle.com/competitions/m5-forecasting-accuracy/overview) · [대회 결과 논문](https://doi.org/10.1016/j.ijforecast.2021.11.013)
- 기상, 경제 및 유가 원천. [Open-Meteo Historical Weather](https://open-meteo.com/en/docs/historical-weather-api) · [ALFRED 데이터 정의](https://alfred.stlouisfed.org/help/downloaddata) · [EIA WPSR 아카이브](https://www.eia.gov/petroleum/supply/weekly/archive/)
