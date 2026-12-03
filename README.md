# Spark 기반 소매 판매 수요 예측

Apache Spark로 Walmart M5 일별 판매량에 기상, 경제지표, 휘발유 가격을 결합한다. 외부 변수가 판매량 예측 정확도에 추가 정보를 제공하는지 평가하고, 저장 형식, 조인, 파티션, 캐시 및 입력 규모가 Spark 처리 성능에 미치는 영향을 측정한다. 빅데이터 분산처리 시스템 과목의 기말 프로젝트이며 발표 시간은 3~4분이다.

## Quick Start — Demo

Python 3.12와 JDK 11을 권장한다. 체크아웃 루트에서 PySpark 의존성을 준비한 후 실행한다.

```bash
python -m pip install -r requirements.txt
python -m scripts.run_demo
```

**SYNTHETIC DATA DEMO**는 생성한 합성 데이터로 Spark 변환·시점 조인·28일 예측·소규모 벤치마크를 실행한다. 필수 환경을 준비한 뒤에는 인터넷, 원본 데이터, API 인증 없이 실행된다. 결과는 `results/demo/<run_id>/`에 저장한다. [Windows·Linux 실행 안내 및 실측](docs/demo.md)

## 연구 질문

1. 기상, 경제지표, 휘발유 가격을 각각 추가하거나 함께 사용할 때 기본 모델 대비 예측 오차가 어떻게 달라지는가?
2. 오차 차이는 예측 시점, 주, 상품 카테고리에 따라 어떻게 달라지는가?
3. 입력 규모가 달라질 때 Spark 저장 형식, 조인 전략, 파티션 구성 및 캐시 사용의 시간·자원 비용은 어떻게 달라지는가?

## 데이터 출처

| 출처 | 사용할 데이터 |
| --- | --- |
| [Walmart M5 Forecasting – Accuracy](https://www.kaggle.com/competitions/m5-forecasting-accuracy/data) | 상품·매장별 일 판매량, 달력, 주별 판매 가격. 전체 판매 파일의 일별 변환 기준으로 30,490개 시계열 × 1,941일 = 59,181,090행을 예상한다. |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) | 주별 대표 도시 3개의 동일 가중치 평균, ERA5-Land 기온과 ERA5 강수량 |
| [FRED/ALFRED](https://fred.stlouisfed.org/docs/api/fred/realtime_period.html) | 주 실업률과 전국 CPI, 기준 시점의 ALFRED 빈티지 |
| [EIA Weekly Retail Gasoline Prices](https://www.eia.gov/dnav/pet/pet_pri_gnd_dcus_nus_w.htm) | CA·TX·WI를 각각 PADD 5·3·2로 연결한 주간 가격 및 당시 공개 증빙 |

## 실험 계획

- 전체 Spark DataFrame ETL 목표는 59,181,090행이다. 판매량을 Wide에서 Long으로 펼쳐 달력과 차원을 Left Join하고 Parquet으로 저장한다. 모델 학습 규모는 소규모 실행 이후 별도로 정한다.
- 학습은 2011-01-29~2016-03-27, 검증은 2016-03-28~2016-04-24, 시험은 2016-04-25~2016-05-22다. 검증과 시험은 직전 기준일에서 다음 28일의 일별 판매량을 예측한다.
- 계절 순진 예측과 모델 A~E(공통, 기상 추가, 경제 추가, 유가 추가, 전체 결합)를 MAE·RMSE·WAPE로 비교한다. A~E의 학습·평가 키와 탐색 예산을 통일하고 GBTRegressor를 우선 검토한다.
- 후향적 실험에서 기준일까지의 기상 재분석만 사용한다. 경제·유가는 당시 공개가 입증된 기준 시점의 마지막 가용값을 28일 동안 유지한다. 이후 실제 판매량·기상과 이후 공개·개정된 경제·유가는 입력에서 제외한다. M5 상품 가격과 가격 파생값은 모든 모델에서 제외한다. 유가 결측은 주 실험에 유지하며, 3개 주에서 모두 유가가 확인된 학습 기준일로 제한한 민감도 분석도 구성한다.
- CSV·Parquet, 일반·Broadcast Join, 셔플 파티션 4·8·16·32, 캐시 유·무, 입력 규모 10·50·100%를 요인별로 최소 3회 반복 비교한다. 현재 단계는 상세 설계이며 ETL과 학습·성능 실행 결과는 아직 없다.

## 개발 환경

Windows WSL2의 Ubuntu 24.04에서 기존 `~/pyspark-env`를 사용한다. Python 3.12.3, OpenJDK 11, PySpark 3.5.9를 확인했다. 실험은 단일 컴퓨터의 Spark 로컬 병렬 처리로 계획한다.

초기 Spark 설정은 `local[8]`, `spark.driver.memory=12g`, `spark.sql.shuffle.partitions=32`, `spark.sql.adaptive.enabled=true`다.

[전체 연구 계획](docs/project_plan.md) · [상세 파이프라인 설계](docs/pipeline_design.md)
