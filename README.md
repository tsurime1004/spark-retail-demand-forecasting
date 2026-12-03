# Spark 기반 소매 판매 수요 예측

Walmart M5 판매 이력에 기상·경제지표·유가의 기준일 가용성을 반영해, 한 기준일에서 미래 28일의 판매량을 예측했다. 판매 이력 전체를 Spark로 처리하고, 별도 반복 벤치마크로 저장 형식·조인·셔플·캐시·입력 규모·로컬 스레드의 영향을 측정했다.

## 핵심 결과

| 범위 | 실측 규모 |
| --- | ---: |
| 전체 Spark ETL | 59,181,090행 |
| 고정 모델 표본 | 3,049개 시계열 (전체의 10%) |
| 최종 재학습 | 5,805,296행, 학습 기준일 68개 |
| 최종 시험 | 모델별 85,372행, 2016-04-25~2016-05-22 |

최종 시험에서 Model C의 WAPE는 **75.2162%**였다. Seasonal Naive 대비 **상대 13.7120% 감소**, 공통 GBT인 Model A 대비 **상대 0.2571% 감소(0.1938%p)**였다. WAPE는 실제 판매량 합으로 나눈 절대 오차 합이며 낮을수록 좋다. 외부 변수의 추가 효과는 공통 모델과의 비교로 해석한다. [최종 연구 보고서](docs/final_report.md)

| 모델 | 입력 | MAE | RMSE | WAPE (%) |
| --- | --- | ---: | ---: | ---: |
| Seasonal Naive | 마지막 7일 판매 반복 | 1.2232 | 2.7082 | 87.1688 |
| A | 판매 이력, 범주, 달력, 리드타임 | 1.0582 | 2.2854 | 75.4100 |
| B | A + 기상 | 1.0574 | 2.2839 | 75.3528 |
| C | A + 경제지표 | 1.0555 | 2.2732 | 75.2162 |
| D | A + 유가 | 1.0562 | 2.2767 | 75.2654 |
| E | A + 기상·경제지표·유가 | 1.0570 | 2.2804 | 75.3214 |

## Quick Start — Demo

합성 데이터로 Spark 변환·시점 조인·28일 예측·단회 미니 벤치마크를 구동한다. Python 3.12와 JDK 11을 권장하며 `requirements.txt`에 PySpark 3.5.9가 고정돼 있다. 준비된 Python 환경에서 프로젝트 루트로 이동해 실행한다.

```bash
python -m pip install -r requirements.txt
python -m scripts.run_demo
```

의존성이 설치된 환경에서는 실행 명령만 필요하다. 원본 M5, 기존 모델, API 인증, 외부 네트워크 없이 실행된다. 기본 `local[2]`의 실행 시간 **74.22초**는 WSL2 Ubuntu 24.04.4, Python 3.12.3, Java 11, PySpark 3.5.9의 루프백 전용 격리 환경에서 측정했다. 결과는 `results/demo/<run_id>/`에 생성된다. Windows 네이티브 실행은 미검증이다. 합성 지표 및 단회 시간은 실제 연구 결과와 분리해 보존한다. [Demo 문서](docs/demo.md)

## 처리 구조 및 데이터

```text
M5 Wide → Long → 달력·상품 가격 조인 → 전체 이력 Parquet
외부 자료 → 기상·경제 빈티지·유가 증빙 → 기준일별 가용성 스냅샷
판매 이력·스냅샷 → 특징·레이블 분리 → 시간순 검증 → 설정 동결
    → GBT 재학습 → 예측 저장 및 체크섬 검증 → 최종 시험
전체 이력·중첩 표본 → 별도 Spark 반복 벤치마크
```

판매·달력·가격은 Walmart M5, 기상은 Open-Meteo의 ERA5-Land/ERA5, 경제는 FRED/ALFRED, 유가는 EIA WPSR을 사용했다. 판매 창은 기준일 이하로 자르고 경제·유가는 공개일과 빈티지로 제한했다. 당시 사용 가능 여부를 확인할 수 없는 상품 가격과 파생값은 모델 입력에서 제외했다. [전체 ETL](docs/etl_full_scale.md) · [외부 데이터 통합](docs/external_data_integration.md) · [특징 생성](docs/feature_engineering.md)

## Spark 벤치마크

별도 워밍업 후 23개 조건을 **각 3회, 총 69회** 측정했다. 아래는 동일 논리 작업에서의 중앙값이다.

| 비교 | 주요 결과 |
| --- | --- |
| CSV / Parquet | 전체 59,181,090행에서 비압축 CSV 19.499초, Snappy Parquet 7.320초(2.66×) |
| SortMergeJoin / BroadcastHashJoin | 8.108초 / 4.688초(1.73×), 달력 미매칭 0건 |
| 셔플 파티션 4–96 | 최저 중앙값은 8개에서 1.771초, 전체 조건 1.771~1.871초 |
| 캐시 | 50% 집계 4회 합계 미사용 4.610초, 사용 7.794초 |
| 입력 규모 | 10% 0.793초, 50% 1.499초, 100% 2.447초 |
| 로컬 스레드 | 50% 입력에서 `local[1]` 5.988초, `local[8]` 1.679초(3.57×), `local[16]` 1.666초(3.59×) |

Spark 결과 검증은 WSL2 단일 호스트의 로컬 병렬 처리 범위다. [실행 조건·개별 실측·Shuffle 지표](docs/spark_benchmark.md)

## 개발 환경 및 실제 연구 재현

실험 장비는 Windows WSL2 Ubuntu 24.04.4, Intel Core i9-14900HX, 논리 CPU 32개, WSL 메모리 한도 24GB, 스왑 8GiB였다. Java 11, Python 3.12.3, PySpark 3.5.9를 사용했다. 최종 학습은 `local[8]`, driver 12g, SQL 셔플 64, GBT 입력 파티션 32, AQE 활성화 조건이었다.

실제 연구 재현에는 출처별 이용 조건에 따라 확보한 입력과 중간 산출물이 필요하다. [M5 원본 파일 및 스키마](docs/data_audit_m5.md)와 [외부 데이터 준비](docs/external_data_integration.md)를 확인하고, [10·50·100% ETL 실행 명령](docs/etl_full_scale.md#구현과-실행) 및 [특징·검증·시험의 단계별 안내](docs/final_report.md#16-재현-방법-및-demo)를 순서대로 적용한다.

새 체크아웃에서 `task052_features_d`는 검증 특징 CLI로 생성한다. 후보와 fold 집계는 CLI가 생성하며, `task052_validation_summary.json`은 기존 로컬 파일을 복원하거나 구성 요소를 수동으로 조립한다. 최종 평가는 이 두 경로와 `task051_stage_b/pilot_summary.json`을 읽는다. 벤치마크는 10·50·100% 이력·Wide 스테이징 및 설정에 지정된 최종 예측 경로를 필요로 한다. 새 체크아웃에서 전체 연구 재현은 미검증이다. [검증 산출물의 입력·명령 및 조립표](docs/final_report.md#검증-결과-생성과-통합-json-조립)

선행 산출물을 모두 준비한 뒤 아래 진입점을 사용한다. 예시는 최종 평가 경로가 아직 없는 새 체크아웃 기준이며, 벤치마크의 기본 보호 경로와 같은 이름을 사용한다. [최종 평가 선행 산출물과 보호 절차](docs/final_evaluation.md) · [벤치마크 입력과 통제 변수](docs/spark_benchmark.md)

```bash
export SPARK_LOCAL_IP=127.0.0.1
for phase in freeze prepare fit predict evaluate; do
  python -m scripts.run_m5_final "$phase" --output data/processed/task053_final || break
done

# 별도 실행. configs/m5_spark_benchmark.json의 보호 대상 예측 경로를 확인한 뒤 실행
python -m scripts.run_m5_benchmark --output data/processed/repro_benchmark
```

## 저장소 구조

| 경로 | 내용 |
| --- | --- |
| [configs/](configs/) | 특징 허용 목록, 모델·검증·벤치마크 설정 |
| [scripts/](scripts/) | Demo, 전처리, 학습·평가와 Spark 벤치마크 실행 진입점 |
| [src/](src/) | 수집, 전처리, 특징, 모델, 벤치마크, 합성 Demo 구현 |
| [tests/](tests/) | 스키마·기준일 경계·시험 보호·Spark 계획과 Demo 검증 |
| [docs/](docs/) | 원본 감사, 방법론, 실행 기록 및 최종 연구 문서 |

## 연구 한계

모델 학습은 10% 시계열과 단일 최종 시험 기간에 한정되며, 결과 차이의 통계적 유의성과 인과관계는 검증하지 않았다. Rolling-Origin 비교는 주 검증에서 선택한 설정을 앞선 기준일에 소급 적용했다. 주 평균 기상과 후향적 재분석, 전날까지 공개된 경제 빈티지, 일부 유가 공개 증빙 결측 또한 입력 범위를 제한한다. 관측 판매량은 실제 수요의 대리 지표다. Spark 시간에는 단일 호스트의 OS 파일 캐시, 입력 배치 및 압축 조건의 영향이 포함된다. [한계와 후속 검증](docs/final_report.md#15-연구-한계-및-향후-연구-방향)

[최종 연구 보고서](docs/final_report.md) · [모델 검증](docs/model_validation.md) · [최종 시험](docs/final_evaluation.md) · [Spark 벤치마크](docs/spark_benchmark.md) · [Demo](docs/demo.md)
