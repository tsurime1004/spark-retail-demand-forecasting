# EIA 주간 일반 휘발유 소매가격 검증

## 자료 정의와 지역 선정

EIA-878 표본조사의 주간 일반 등급 휘발유 소매가격(모든 배합)이다. 소비자가 주유기에 지불하는 세금 포함 가격의 지역 가중평균 추정치이며 단위는 USD/미국 갤런이다. 역사 시계열의 `End Date`는 월요일 가격의 기준일이다. 당시 EIA는 표본 판매점에 전화해 월요일 오전 8시의 가격을 조사했다. [EIA 가격 목록](https://www.eia.gov/dnav/pet/PET_PRI_GND_A_EPMR_PTE_DPGAL_W.htm) · [2018년 변경 이전 EIA 조사 방법](https://www.eia.gov/petroleum/gasdiesel/gas_meth_archive/arch_gas_proc-methods.php)

California와 Texas의 주별 계열은 각각 `EMM_EPMR_PTE_SCA_DPG`, `EMM_EPMR_PTE_STX_DPG`이며 연구 기간에 각각 333주를 확보했다. Wisconsin은 같은 정의의 공식 목록에 없고, 해당 주 코드로 조회한 Navigator 페이지도 시계열 대신 오류 화면을 반환했다. 세 주의 지리적 집계 수준을 일치시키기 위해 아래 PADD 가격을 사용한다. 주별 두 계열은 커버리지 비교용으로 보존했다. PADD 평균을 개별 주나 점포의 실현 가격으로 해석하지 않는다. [EIA PADD 분류](https://www.eia.gov/petroleum/weekly/includes/padds.php)

| M5 판매 지역 | 선정 지역 | EIA 시계열 ID |
| --- | --- | --- |
| California | West Coast (PADD 5) | `EMM_EPMR_PTE_R50_DPG` |
| Texas | Gulf Coast (PADD 3) | `EMM_EPMR_PTE_R30_DPG` |
| Wisconsin | Midwest (PADD 2) | `EMM_EPMR_PTE_R20_DPG` |

## 접근, 이용 조건과 조회 범위

EIA API v2는 등록 키가 필요하다. 비인증 요청은 HTTP 403이었다. 이번 수집은 키가 필요 없는 공식 Petroleum Navigator 주간 HTML과 Weekly Petroleum Status Report(WPSR) 보관본 HTML·CSV로 완료했다. API가 별도로 필요하면 EIA에 등록해 이메일로 받은 키를 로컬 환경 변수 `EIA_API_KEY`에 설정하고 API 클라이언트의 `api_key` 값으로 전달한다. 이번 스크립트는 키를 읽거나 저장하지 않는다. EIA 정부 간행물과 데이터는 재사용 가능하며 결과에 U.S. Energy Information Administration을 출처로 표기한다. [API 등록과 약관](https://www.eia.gov/opendata/register.php) · [EIA 저작권과 재사용](https://www.eia.gov/about/copyrights_reuse.php)

`data/raw/fuel/`에 공식 응답 본문 7개와 출처 URL·수집 UTC 메타데이터 7개를 저장했다. Navigator 요청에는 `f=W`, `n=PET`, `s=<series_id>`를 사용했다. 페이지는 날짜 필터가 없는 전체 역사 응답이며 원본 그대로 보존했다. 검사는 2010-01-01~2016-05-22에 해당하는 월요일 333개(2010-01-04~2016-05-16)를 대상으로 했다. 시작일 직전의 2009-12-28 가격도 원본에서 확인해 2010년 첫 주 이전 이력의 후보를 확보했다. 그 값의 첫 공개일은 확인하지 않았다. 연구 기간 이후 원본에 포함된 레코드는 검증 범위와 예측 입력에서 제외한다.

## 파일 크기, 행 수, 기간 및 무결성

| 원본 | 바이트 | 전체 관측·데이터 행 | 전체 관측 기간 | 수집 UTC | SHA-256 |
| --- | ---: | ---: | --- | --- | --- |
| `EMM_EPMR_PTE_R50_DPG.html` | 188,741 | 1,804 | 1992-05-11~2026-11-30 | 2026-12-01T18:11:24.829304+00:00 | `a7f8bed000d23bfb916077cc4914fc553d81541d0443060bcabf56bf3fac0274` |
| `EMM_EPMR_PTE_R30_DPG.html` | 188,741 | 1,804 | 1992-05-11~2026-11-30 | 2026-12-01T18:11:26.275914+00:00 | `dc103bcf8f633ffd729dd35e88ab742dfac2ef55b349be44900fc3b2e93d9793` |
| `EMM_EPMR_PTE_R20_DPG.html` | 189,744 | 1,804 | 1992-05-11~2026-11-30 | 2026-12-01T18:11:28.206116+00:00 | `a2fab0289bcf9cf36bd81542e9a9d269ee121675136eb29142b7d40ce271f949` |
| `EMM_EPMR_PTE_SCA_DPG.html` | 146,238 | 1,385 | 2000-05-22~2026-11-30 | 2026-12-01T18:11:29.023673+00:00 | `ea3a7d4acf93eaab4e03225504f789966c81fa5a8b243caa2d773a079fea9c9c` |
| `EMM_EPMR_PTE_STX_DPG.html` | 145,798 | 1,383 | 2000-06-05~2026-11-30 | 2026-12-01T18:11:30.869333+00:00 | `2cc24a7886f44dae86f9e9aef4a3fe00ff983eb132151d6ee7ccb90f23e932f9` |
| `wpsr_2016-04-20.html` | 62,029 | 해당 없음 | 발행일 2016-04-20 | 2026-12-01T18:11:31.165185+00:00 | `1ee187685c4dcbeba9c4bf65d1b9fc826faa199c09274b97c5f5690ad3808dc8` |
| `wpsr_2016-04-20_table14.csv` | 8,363 | 72 | 주간 블록 2016-02-01~2016-04-18 | 2026-12-01T18:11:31.207581+00:00 | `168542d6fcfeb391dacaca1b17a913893cbdc44a3baaaba744839715e6577a5b` |
WPSR CSV의 전체 행 수는 월간·주간 블록 모두를 포함하며 헤더와 파일 끝 표식은 제외했다. WPSR HTML은 공개일을 확인하는 문서다.

## 기간 내 품질

다섯 계열 모두 333/333주(100%)를 확보했다. 기대 월요일 누락, 날짜 중복, 값 결측, 비수치 및 범위 이상(0 이하 또는 10 USD/갤런 초과)은 모두 0건이다. 범위는 오류 선별 기준이다.

| 계열 | 가격 범위 (USD/갤런) | 최대 주간 절대 변화 (USD/갤런) | 2009-12-28 가격 |
| --- | --- | ---: | ---: |
| EMM_EPMR_PTE_R50_DPG | 2.141~4.409 | 0.372 | 2.860 |
| EMM_EPMR_PTE_R30_DPG | 1.526~3.823 | 0.218 | 2.466 |
| EMM_EPMR_PTE_R20_DPG | 1.518~4.010 | 0.316 | 2.557 |
| EMM_EPMR_PTE_SCA_DPG | 2.295~4.659 | 0.483 | 2.933 |
| EMM_EPMR_PTE_STX_DPG | 1.519~3.850 | 0.224 | 2.458 |

## 역사적 가용성 및 개정

당시 EIA 방법서에서 통상 월요일 오후 약 5시(미 동부시간)에 발표하고 공휴일에는 화요일에 발표하되 월요일 기준 가격을 유지한다고 확인했다. 2025년 4월부터 적용된 화요일 오전·휴일 주 수요일 일정과 구분한다. 전체 기간의 개별 최초 공개 날짜와 시각은 확인하지 않았으며 관측 날짜나 일반 휴일 규칙으로 실제 발표일을 생성하지 않았다. [당시 방법서](https://www.eia.gov/petroleum/gasdiesel/gas_meth_archive/arch_gas_proc-methods.php) · [2025년 공개일 변경 공지](https://www.eia.gov/petroleum/gasdiesel/notice.php)

2016-04-20자 WPSR 표 14와 현재 Navigator에서 2016-02-01~2016-04-18의 PADD별 12개 값, 총 36개가 모두 일치했다. 이는 해당 아카이브와 현재 값의 대조 결과다. 현재 역사 페이지에는 레코드별 최초 발간 시각이나 빈티지·수정 이력이 없다. 대조하지 않은 기간의 수정 가능성은 남아 있고, 2018-05-14 표본·추정 방법 변경은 분석 기간 밖의 비교 단절로 기록한다. [2016-04-20 WPSR](https://www.eia.gov/petroleum/supply/weekly/archive/2016/2016_04_20/wpsr_2016_04_20.php) · [방법 변경 안내](https://www.eia.gov/petroleum/gasdiesel/gas_proc-methods.php)

### 2016-04-24 기준일 후보

세 PADD의 최신 관측일은 **2016-04-18**이며 **2016-04-20** 공개 WPSR로 해당 값이 이미 이용 가능했음을 확인했다. 4월 20일은 검증 가능한 공개일이며, GDFU에서의 최초 공개 날짜·시각을 단정하지 않는다. 다음 관측일은 기준일 이후인 2016-04-25다.

| 지역 | 당시 확인 가격 (USD/갤런) |
| --- | ---: |
| West Coast (PADD 5) | 2.591 |
| Gulf Coast (PADD 3) | 1.910 |
| Midwest (PADD 2) | 2.057 |

## As-of Join과 특징 후보

판매 주를 PADD에 매핑한 후 예측 기준 시각에 공개가 확인된 가격 중 최신 관측일을 선택한다. 동일 관측일에 여러 버전이 있으면 기준 시각까지 알려진 마지막 버전을 선택한다. 최초 공개가 입증되지 않아도 당시 WPSR의 발행일을 보수적 가용일로 사용할 수 있다. 날짜만 확인된 자료는 기준일 전날까지 공개된 경우를 사용한다. 공개 근거가 없는 행의 가용일은 미확인으로 두고, 더 이전의 확인된 값 또는 결측으로 처리한다.

기준 시점의 가격을 향후 28일의 입력으로 고정하는 방안을 검토했다. 이 방법은 기간 중 실제 가격의 변동을 반영하지 않는다. 1주·4주 수익률에 해당하는 가격 변화율(`p_t / p_(t-k) - 1`), 4주 평균 대비 편차, 마지막 관측으로부터 경과일을 후보로 두고, 각 항은 기준 시점에 가용한 동일한 계열·버전으로 산출한다. 과거 주가 누락되면 그 간격의 변화율은 결측으로 둔다. 미래 실현 가격은 입력에서 제외한다. 기준일 최종 확정, 전체 역사 공개·개정 근거, 파생변수 채택 여부는 미확정이다.

## 재현 및 Git

```bash
python3 src/ingestion/download_fuel.py
python3 src/ingestion/download_fuel.py --verify-only
```

표준 라이브러리만 사용한다. 원본이 존재하면 재사용해 검증한다. 새 스냅샷은 `--output-dir`로 다른 경로에 저장할 수 있다. 원본, 수집 메타데이터 및 로컬 인증용 `.env`, `.env.local` 경로는 Git에서 제외된다. 판매량과 조인하거나 모델을 구현하지 않았다.
