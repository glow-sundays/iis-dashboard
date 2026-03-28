# IIS Server Dashboard

IIS 서버 로그를 실시간으로 수집·분석하여 Grafana로 시각화하는 모니터링 시스템입니다.
파일 I/O 없이 IIS HttpModule에서 Kafka로 직접 전송하고, ksqlDB로 스트림 집계합니다.

---

## 아키텍처

```
IIS Server
  └─ HttpModule (비동기 전송, 파일 I/O 없음)
       ↓
  Apache Kafka
    ├─ iis-logs-raw          (원본 로그)
    ├─ iis-logs-aggregated   (집계 결과)
    └─ iis-alerts            (이상 감지 알림)
       ↓
  ksqlDB (SQL 기반 스트림 집계)
       ↓
  Grafana OSS (http://localhost:3000)
```

---

## 기술 스택

| 역할 | 기술 |
|------|------|
| 로그 수집 | IIS HttpModule (C#, Confluent.Kafka) |
| 메시지 큐 | Apache Kafka 7.6 |
| 스키마 관리 | Confluent Schema Registry |
| 스트림 처리 | ksqlDB 0.29 |
| 시각화 | Grafana OSS (무료) |
| 인프라 | Docker Compose |

---

## 사전 요구사항

- Docker 20.10 이상
- Docker Compose 2.x 이상
- IIS 서버 (.NET Framework 4.5 이상)
- NuGet 패키지: `Confluent.Kafka`

---

## 디렉토리 구조

```
iis-dashboard/
├── docker-compose.yml               # 전체 스택 실행 설정
├── IisKafkaModule.cs                # IIS HttpModule 소스
├── ksqldb/
│   └── queries.sql                  # 스트림 집계 쿼리
└── grafana/
    └── provisioning/
        ├── datasources/
        │   └── ksqldb.yml           # Grafana 데이터소스 자동 등록
        └── dashboards/
            ├── dashboard.yml        # 대시보드 프로바이더 설정
            └── iis-dashboard.json   # 대시보드 패널 정의
```

---

## 실행 방법

### 1. 모니터링 스택 실행

```bash
# 전체 스택 시작
docker-compose up -d

# 컨테이너 상태 확인
docker-compose ps

# 로그 확인
docker-compose logs -f kafka
docker-compose logs -f ksqldb-server
```

### 2. Grafana 접속

```
URL: http://localhost:3000
ID : admin
PW : admin1234
```

대시보드는 자동으로 로드됩니다. 별도 설정 불필요합니다.

### 3. ksqlDB CLI 접속 (디버깅용)

```bash
docker exec -it ksqldb-cli ksql http://ksqldb-server:8088

# 스트림 목록 확인
ksql> SHOW STREAMS;

# 실시간 로그 확인
ksql> SELECT * FROM iis_logs_raw EMIT CHANGES;
```

---

## IIS HttpModule 설치

### 1. 프로젝트 설정

Visual Studio에서 클래스 라이브러리 프로젝트를 생성하고 NuGet 패키지를 설치합니다.

```bash
Install-Package Confluent.Kafka
```

### 2. 모듈 빌드 및 배포

`IisKafkaModule.cs`를 빌드한 뒤, 생성된 DLL을 IIS 서버의 `bin` 폴더에 복사합니다.

### 3. web.config 등록

```xml
<system.webServer>
  <modules>
    <add name="IisKafkaModule" type="IisKafkaModule" />
  </modules>
</system.webServer>
```

### 4. Kafka 주소 변경

`IisKafkaModule.cs` 내 BootstrapServers를 실제 Kafka 서버 주소로 변경합니다.

```csharp
BootstrapServers = "your-kafka-host:9092",
```

---

## 대시보드 패널

| 패널 | 타입 | 설명 |
|------|------|------|
| 초당 요청수 (RPS) | Stat | 실시간 트래픽 현황 |
| 평균 응답시간 | Stat | ms 단위, 임계치 초과 시 빨간색 |
| 5xx 에러 수 | Stat | 서버 에러 건수 |
| 4xx 에러 수 | Stat | 클라이언트 에러 건수 |
| 요청수 / 에러율 추이 | 시계열 | 시간대별 트래픽 흐름 |
| HTTP 상태코드 분포 | 도넛 차트 | 200 / 301 / 400 / 500 비율 |
| Top 10 URI | 테이블 | 가장 많이 호출된 엔드포인트 |
| Top 10 IP | 테이블 | 의심 IP 탐지 (100건↑ 빨간색) |
| 평균 응답시간 추이 | 시계열 | 시간대별 성능 추이 |

---

## ksqlDB 집계 쿼리 목록

| 쿼리 | 집계 주기 | 설명 |
|------|-----------|------|
| `stats_per_minute` | 1분 | 전체 RPS, 평균 응답시간, 에러수 |
| `stats_per_uri` | 5분 | URI별 요청수 / 평균 응답시간 |
| `stats_per_status` | 1분 | HTTP 상태코드별 분포 |
| `stats_per_ip` | 1분 | IP별 요청수 |
| `iis_alerts` | 1분 | 분당 100건 초과 IP 감지 |
| `iis_alerts_5xx` | 1분 | URI별 500 에러 50건 초과 감지 |

---

## 포트 정리

| 서비스 | 포트 |
|--------|------|
| Kafka | 9092 |
| Schema Registry | 8081 |
| ksqlDB | 8088 |
| Grafana | 3000 |
| Zookeeper | 2181 |

---

## 종료

```bash
# 스택 중지
docker-compose down

# 볼륨까지 삭제 (Grafana 데이터 초기화)
docker-compose down -v
```
