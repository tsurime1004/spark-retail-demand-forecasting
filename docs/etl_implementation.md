# M5 Spark ETL 초기 구현 및 소규모 검증

## 구현과 실행

명시적 Spark CSV 스키마와 헤더 검사를 적용했다. 원본 판매 시계열 30,490개와 가격 6,841,121행을 검증했다. 판매 키와 원본 ID, 판매 셀의 음수 및 결측, 달력 키와 날짜 연속성, 가격 키와 가격값을 검사했다. Long 변환은 표본에만 적용했다.

실행 환경은 WSL2, OpenJDK 11.0.33.1, Python 3.12.3, PySpark 3.5.9다. 초기 설정은 local[8], driver 12g, shuffle 32, AQE 활성화다. 실행 인자 --master, --driver-memory, --shuffle-partitions, --aqe 또는 --no-aqe로 새 프로세스의 Spark 설정을 바꿀 수 있다.

```bash
SPARK_LOCAL_IP=127.0.0.1 /usr/bin/time -v ~/pyspark-env/bin/python -m scripts.run_m5_etl_sample --output data/interim/m5_etl_sample_task031_final
SPARK_LOCAL_IP=127.0.0.1 ~/pyspark-env/bin/python -m unittest discover -s tests -p test_m5_etl.py -v
```

재실행할 때는 data/interim 또는 data/processed 아래의 새 샘플 경로를 사용한다. --sample-size는 1~304, --block-size는 결합 출력에 사용할 128 또는 256을 지정한다.

## 실측 표본과 변환

주·매장·카테고리 층 내에서 고정 입력 41의 시계열 키 해시로 순위를 매겼다. 동일 순위를 층별로 먼저 배정해 30개 층에 10개씩, 총 300개 시계열(0.984%)을 뽑았다. CA 120개, TX 90개, WI 90개이며 10개 매장과 3개 카테고리가 모두 포함된다. 층화 표본의 비율은 원본의 카테고리 비율을 추정하지 않는다. d_1~d_1941 전체를 사용했다. 예상 582,300행과 실제 행 수가 일치했다.

| 방식 | 블록 | 실측 초 | 행 | 판매 합계 | 0 판매 | Wide 대조 셀 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| posexplode | 128 | 14.71 | 582,300 | 592,205 | 399,560 | 1,800 |
| posexplode | 256 | 7.74 | 582,300 | 592,205 | 399,560 | 1,800 |
| explode | 해당 없음 | 5.72 | 582,300 | 592,205 | 399,560 | 1,800 |
| unpivot | 해당 없음 | 7.35 | 582,300 | 592,205 | 399,560 | 1,800 |

같은 캐시 표본에서 변환과 검증 집계 액션을 합한 시간이다. 표의 측정은 별도의 Wide 셀 대조 액션을 제외한다. 네 조건을 고정 순서로 1회씩 측정해 워밍업과 순서 효과가 포함될 수 있다. 네 조건의 키 수, 날짜 수, 판매 체크섬이 일치했고 중복, 음수·결측 및 일자 인덱스 오류는 0건이다. 1,800셀의 실제 판매값을 시작·끝과 블록 경계에서 대조했다.

## 결합과 저장

판매를 달력의 d 및 가격의 (store_id, item_id, wm_yr_wk)로 Left Join했다. 조인 전후 행은 582,300개, 판매 합계는 592,205개로 유지됐다. 달력 미매칭 0건, 가격 미매칭 103,124건(17.7098%)이다. 가격 미매칭 중 0 판매 행은 103,124개, 양수 판매 행은 0개다. 최초 양수 판매 주와 최초 원본 가격 주는 표본 300개에서 일치했다. 이 관계만으로 판매 가능 여부나 품절을 판단할 수 없다. 결측 가격은 null로 보존하고 historical_sell_price를 예측 시점에 확인된 가격으로 사용하지 않는다.

data/interim/m5_etl_sample_task031_final에 Parquet 2개를 저장했다. 데이터 파일은 합계 3,983,625바이트이며, 개별 크기는 2,034,423, 1,949,202바이트다. 쓰기 파티션을 최대 2개로 줄였고 디렉터리 파티션은 없다. 재로딩 후 컬럼 순서·타입, 행 수, 판매 합계, 가격 null 수와 전체 행 값의 일치를 확인했다. 스키마는 다음과 같다.

```text
struct<store_id:string,item_id:string,wm_yr_wk:int,d:string,dept_id:string,cat_id:string,state_id:string,day_index:int,sales:int,date:date,weekday:string,wday:int,month:int,year:int,event_name_1:string,event_type_1:string,event_name_2:string,event_type_2:string,snap_CA:int,snap_TX:int,snap_WI:int,historical_sell_price:decimal(10,2)>
```

## 시간과 자원

- 프로세스 경과 2:10.04, Spark 실행 함수 126.80초, 원본 검증 16.98초, 결합·진단 30.90초, Parquet 쓰기·재검증 11.07초.
- JVM 피크 RSS 5,773,732 KiB와 GNU time의 Python 실행 피크 RSS 45,108 KiB를 측정했다. 시스템 전체 피크, 셔플·스필 및 전체 임시 디스크 피크는 미측정이다. JVM OOM 없이 완료했다.
- 긴 실행 계획 출력 생략 및 큰 태스크 바이너리 경고가 있었다. 256열 블록을 전체 규모 이전의 다음 확대 실험에 우선 적용하고 Wide Parquet 스테이징과 블록별 중간 출력을 비교한다. 파일의 작은 크기는 이 표본과 두 출력 파티션에서 측정한 값이다. 전체 규모 전에 GC·스필·임시 저장·파일 크기를 다시 측정해 파티션 수와 쓰기 방식을 결정한다.
- 표준 unittest 4개 통과, 실패 0개. 변환·0·합계·날짜 인덱스, 판매 결측·음수 거부, 중복 키, Left Join 행 보존·null 가격, Parquet 일관성을 시험했다.

유가 전체 기간 공개·개정 이력, 상품 가격의 예측 시점별 가용성, 외부 데이터 통합과 As-of Join, 28일 특징과 정보 누출 테스트, GBT 학습, 전체 변환과 반복 벤치마크는 후속 작업이다.
