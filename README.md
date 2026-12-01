# Spark 기반 소매 판매 수요 예측

Apache Spark로 Walmart M5 일별 판매량에 기상, 경제지표, 휘발유 가격을 결합한다. 외부 변수가 판매량 예측 정확도에 추가 정보를 제공하는지 평가하고, 저장 형식, 조인, 파티션, 캐시 및 입력 규모가 Spark 처리 성능에 미치는 영향을 측정한다. 빅데이터 분산처리 시스템 과목의 기말 프로젝트이며 발표 시간은 3~4분이다.

## 연구 질문

1. 기상, 경제지표, 휘발유 가격을 각각 추가하거나 함께 사용할 때 기본 모델 대비 예측 오차가 어떻게 달라지는가?
2. 오차 차이는 예측 시점, 주, 상품 카테고리에 따라 어떻게 달라지는가?
3. 입력 규모가 달라질 때 Spark 저장 형식, 조인 전략, 파티션 구성 및 캐시 사용의 시간·자원 비용은 어떻게 달라지는가?

## 데이터 출처

| 출처 | 사용할 데이터 |
| --- | --- |
| [Walmart M5 Forecasting – Accuracy](https://www.kaggle.com/competitions/m5-forecasting-accuracy/data) | 상품·매장별 일 판매량, 달력, 주별 판매 가격. 전체 판매 파일의 일별 변환 기준으로 30,490개 시계열 × 1,941일 = 59,181,090행을 예상한다. |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) | 매장 또는 대표 지점의 과거 기온, 강수량 후보 |
| [FRED/ALFRED](https://fred.stlouisfed.org/docs/api/fred/realtime_period.html) | CPI, 실업률 후보와 과거 시점에 공개된 값의 이력 |
| [EIA Weekly Retail Gasoline Prices](https://www.eia.gov/dnav/pet/pet_pri_gnd_dcus_nus_w.htm) | 주간 일반 휘발유 소매가격과 발표 시점 |

## 실험 계획

- Spark DataFrame으로 일별 판매 테이블을 구성하고 외부 데이터 결합 전후의 키 유일성, 행 수, 결측률을 확인한다.
- 하나의 공통 예측 기준 시점에서 다음 날부터 28일째까지 상품·매장별 일별 판매량을 예측한다. 모델 A~E는 각각 기본, 기본+기상, 기본+경제지표, 기본+유가, 전체 결합이며 같은 학습 데이터와 평가 조건을 적용한다.
- 예측 기준 시점 이후의 실제 판매량, 기상 관측값, 경제지표 및 유가 정보는 28일 전체의 입력에서 제외한다. 외부 변수의 미래 가용성과 대응 방법은 데이터 확보 후 검토한다.
- CSV·Parquet, 조인 전략, 읽기·셔플 파티션, 캐시 및 데이터 규모를 통제된 조건에서 반복 측정한다. 실행 시간과 입력·셔플·디스크 사용량을 함께 기록한다.
- 현재 단계는 저장소 초기화다. 59,181,090행은 원본 파일 구조를 바탕으로 한 계산값이며 실측 행 수와 실험 결과는 이후 작업에서 기록한다.

## 개발 환경

Windows WSL2의 Ubuntu 24.04에서 기존 `~/pyspark-env`를 사용한다. Python 3.12.3, OpenJDK 11, PySpark 3.5.9를 확인했다. 실험은 단일 컴퓨터의 Spark 로컬 병렬 처리로 계획한다.

초기 Spark 설정은 `local[8]`, `spark.driver.memory=12g`, `spark.sql.shuffle.partitions=32`, `spark.sql.adaptive.enabled=true`다.

[전체 연구 계획](docs/project_plan.md)
