# SYNTHETIC DATA DEMO

교수자와 외부 사용자가 원본 데이터나 인증 없이 Spark 파이프라인을 실행할 수 있는 데모다. 파일의 M5 형태와 지역·카테고리 라벨은 설명용이다. 판매량과 외부 데이터는 전부 고정 seed로 생성한 합성값이다. 데모의 예측 오차와 한 번씩 측정한 처리 시간은 데모에서 관찰된 값이며, 실제 Walmart 모델 성능과 69회 Spark 연구 벤치마크는 별도의 실험이다.

## 환경 및 실행

Python 3.12와 Java 11을 권장한다. `requirements.txt`가 PySpark 3.5.9를 고정한다. 의존성을 사전에 준비하면 원본 M5, 생성 Parquet, Kaggle 계정, FRED/EIA 키, 기존 모델, 외부 API 연결 없이 실행할 수 있다. 동일 호스트의 Spark 내부 통신에는 루프백을 사용한다.

### Windows PowerShell

JDK를 준비하고 명령이 실행되는지 확인한다. PATH로 Java를 찾지 못하면 현재 PowerShell에서 `$env:JAVA_HOME`에 JDK 디렉터리를 설정한다. 체크아웃 루트에서 실행한다.

```powershell
java -version
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m scripts.run_demo
```

### Linux / WSL

```bash
java -version
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m scripts.run_demo
```

가상환경에서 `python`이 해당 인터프리터라면 기본 명령은 `python -m scripts.run_demo`다. 의존성이 이미 설치되어 있다면 설치 단계는 생략할 수 있다.

### 옵션

```text
python -m scripts.run_demo --help
python -m scripts.run_demo --master "local[4]"
python -m scripts.run_demo --driver-memory 4g
python -m scripts.run_demo --output results/demo/custom_run
```

기본값은 `local[2]`, 드라이버 2g, 셔플 파티션 4다. `--output`은 체크아웃 기준 `results/demo` 아래의 새로운 하위 경로다. 기본 실행은 실행별로 다른 디렉터리를 만든다.

## 생성, 평가 및 산출물

- Seed 42로 매장 6개, 상품 9개, CA·TX·WI와 FOODS·HOBBIES·HOUSEHOLD의 시계열 54개를 생성한다. 155일 판매량은 요일 효과와 난수 및 간헐적인 0을 포함한다. 외부 변수는 별도로 생성하며 모델의 순위를 고정하는 규칙을 넣지 않는다.
- 2022-01-03~06-06 이력에 학습 기준일 6개, 검증과 시험 기준일을 각각 둔다. 검증은 2022-04-11 기준일 다음 날부터 28일, 시험은 2022-05-09 기준일 다음 날부터 28일이다. 검증 키 완전성을 검사하며 모델 적합이나 튜닝에는 검증을 사용하지 않는다.
- Calendar, 가격, 지역별 일별 기상, 관측월과 공개 시점이 있는 경제지표, 관측·공개일이 있는 유가를 생성한다. 초기 유가를 일부 비워 시점 조인과 결측 처리를 확인한다. 유가의 증빙 식별자와 `official_report` 필드는 시점 정책 테스트용 합성 메타데이터다.
- 기존 M5 ETL, 공개일 제한 As-of 조인, 판매·기상 Window, 28일 기준선, 모델 허용 목록, 학습 전용 인코딩, 지표 및 Spark 벤치마크 함수로 실제 실행한다. 과거 상업 가격은 ETL 예시로 보존한다. 시험 레이블은 다섯 GBT와 Seasonal Naive의 예측이 저장된 뒤 평가에 결합한다.
- A~E에 동일한 데모 GBT 설정을 사용한다. 반복 2, 깊이 2, stepSize 0.1, maxBins 32, subsamplingRate 1.0, seed 42다. 실제 연구 설정 파일은 별도로 유지된다. 벤치마크는 동일 투영에서 CSV·Parquet과 두 왼쪽 조인을 각각 한 번 수행한다. 실행 계획과 정수 집계·행 수 일치를 검사한다.

터미널에는 `SYNTHETIC DATA DEMO`, Spark 버전과 설정, 각 처리 단계, Wide·Long 행 수, 품질 및 Parquet 확인, 모델별 MAE·RMSE·WAPE, 벤치마크 시간, 성공 여부와 저장 경로가 나온다.

| 파일 또는 디렉터리 | 내용 |
| --- | --- |
| `settings.json`, `generation.json` | 런타임, Spark 및 GBT 설정, 합성 데이터 수와 seed |
| `synthetic_inputs/`, `history/` | 합성 원시 CSV와 검증한 Long Parquet |
| `quality.json`, `availability.json` | 행·키·판매량 검증 및 각 기준일의 공개일 근거 |
| `metrics.json`, `predictions/` | 모델별 시험 지표와 레이블 없는 예측 |
| `benchmark.json`, `benchmark_data/`, `plan_*.txt` | 동일 투영 데이터, 실제 처리 시간, 논리적 결과 검증 및 실행 계획 |
| `runtime.json`, `run.log` | 시간 및 JVM·Python driver별 최고 RSS, 터미널 진행 로그 |

## 오류 해결

- `java -version`이 실패하면 JDK와 PATH 또는 JAVA_HOME을 확인한다. PySpark 가져오기가 실패하거나 버전이 다르면 활성 Python과 `python -m pip show pyspark`를 확인한다.
- Java gateway가 시작되지 않으면 Java 설치 경로와 루프백 연결에 대한 방화벽 설정을 확인한다. Windows에서 Hadoop 로컬 파일 관련 오류가 발생하면 먼저 전체 오류 메시지를 확인하고, 검증된 WSL 환경에서도 같은 명령을 실행할 수 있다.
- 출력 경로가 이미 있거나 데모 경로 밖이면 새 하위 경로를 지정한다. 실패 시 터미널 진단과 해당 실행의 `run.log`를 확인한다. Spark/JVM의 상세 stderr까지 보존하려면 셸에서 전체 출력을 리디렉션한다.

## 독립 실행 실측
WSL2 Ubuntu 24.04.4, Python 3.12.3, OpenJDK 11, PySpark 3.5.9에서 검증했다. Windows 네이티브와 WSL 외 Linux 배포판은 미검증이다.
기본 명령과 CLI 옵션을 각각 별도 소스 복사본에서 실행했다. Git 추적 소스·설정과 신규 데모 코드만 복사했고, 기존 연구 파일이나 로컬 설정은 복사하지 않았다. WSL 네트워크 네임스페이스에는 루프백만 활성화하고 IPv4·IPv6 외부 경로가 비어 있음을 확인했다. 외부 인증 관련 환경 변수를 제거한 채, 이미 설치된 Java·Python·PySpark로 완료했다.
기본 실행은 74.22초로 1~3분 목표를 충족했다. JVM 최고 RSS 2.95 GiB와 Python 드라이버 최고 RSS 84.4 MiB는 각 프로세스의 별도 최고값이다. 드라이버 2g는 JVM 힙 설정이며 RSS에는 힙 밖 메모리도 포함된다.
매장 6, 상품 9, 시계열 54, 155일. 원본 행수 {'sales_train_evaluation': 54, 'calendar': 155, 'sell_prices': 1242, 'weather': 465, 'economics': 28, 'fuel': 48}. seed 42와 요일 변동, 난수, 간헐적 0 판매, 초기 공개 유가 공백을 사용했다.
Wide 54행 → Long 8,370행, 고유 키 8,370, 판매합 30,209개, 0 판매 1,908행, 달력/가격 미매칭 0/0. Parquet 2파일, 32,999바이트, 스키마·행·집계 체크섬 재로딩 일치.
학습/검증/시험 특징 9,072/1,512/1,512행, 유가 누락 특징 행 4,536, 공개 시점·기준선 참조 위반 0건. 예측은 모델별 1,512개 동일 키로 저장 후 시험 레이블을 결합했다.
데모 모델 공동 GBT 설정은 반복 2, 깊이 2, stepSize 0.1, maxBins 32, subsamplingRate 1.0, seed 42다.

| 합성 시험 모델 | MAE | RMSE | WAPE % | 학습 초 |
| --- | --- | --- | --- | --- |
| SeasonalNaive | 2.7513 | 3.4974 | 82.2785 | — |
| A | 1.9964 | 2.4078 | 59.7021 | 1.952 |
| B | 1.9964 | 2.4078 | 59.7021 | 1.031 |
| C | 1.9964 | 2.4078 | 59.7021 | 0.965 |
| D | 1.9964 | 2.4078 | 59.7021 | 0.898 |
| E | 1.9964 | 2.4078 | 59.7021 | 1.001 |

이 합성 실행에서 A~E의 지표는 같았다. 판매 생성 규칙은 외부 변수 효과를 설계하거나 특정 모델의 우위를 보장하지 않는다.

| 미니 벤치마크 | 실측 초 | 입력 행 |
| --- | --- | --- |
| csv | 0.3153 | 8370 |
| parquet | 0.2156 | 8370 |
| SortMergeJoin | 0.4741 | 8370 |
| BroadcastHashJoin | 0.3569 | 8370 |

CSV·Parquet 및 두 왼쪽 조인의 집계가 일치했다. 실제 계획에서 SortMergeJoin과 BroadcastHashJoin을 확인했다. 소량 입력에서 한 번씩 실행한 시간에는 워밍업과 실행 순서의 영향이 있다.

| 실행 단계 | 기본 초 | 옵션 초 |
| --- | --- | --- |
| generate_synthetic_data | 0.01 | 0.01 |
| start_spark | 2.89 | 2.98 |
| wide_to_long_quality_and_parquet | 10.11 | 10.24 |
| point_in_time_features | 15.30 | 15.32 |
| fit_predict_evaluate | 41.73 | 39.01 |
| mini_benchmark | 1.85 | 1.89 |
| stop_spark | 0.96 | 0.51 |

- local[2] / 2g / shuffle 4: 전체 74.22초, JVM RSS 2.95 GiB, Python RSS 84.4 MiB. 보존 경로 `results/demo/run-20261202T032659-586721Z`.
- local[4] / 4g / shuffle 4: 전체 71.28초, JVM RSS 3.23 GiB, Python RSS 83.8 MiB. 보존 경로 `results/demo/custom_run`.
전체 unittest 48개 통과(99.032초). 합성 생성 재현성, 스키마, 연구 경로 보호, Wide/Long, As-of, 미래 판매 교란, 28일 키, 평가 지표를 검사했다.
첫 격리 실행에서 Spark isin에 기준일 튜플을 전달해 배열 리터럴 오류가 발생했다. 기준일 목록으로 변환한 뒤 새 소스 복사본에서 기본 명령과 옵션 실행이 성공했다. 루프백 전용 환경의 MAC 주소 대체, 네이티브 Hadoop 대체, Java 반사 접근 및 계획 문자열 잘림 경고가 기록됐다.
기존 최종 예측과 69회 벤치마크 파일 트리(722개 파일)의 사전·사후 SHA-256이 모두 일치했다. 데모 데이터와 로그는 Git에서 제외된다.
