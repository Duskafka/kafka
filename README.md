# Kafka 예제 (Spring Boot)

[![build](https://github.com/Duskafka/kafka/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/Duskafka/kafka/actions/workflows/build.yml)

Apache Kafka의 기본 사용법부터 주요 기능까지 직접 실행해 볼 수 있는 Spring Boot 예제입니다.
앱을 하나 띄우고 `.http` 파일의 요청을 보내면, 메시지가 오가는 과정이 로그에 나옵니다.
필요하면 Grafana로 처리 현황을 보고, ELK로 로그를 모아 검색할 수도 있습니다.
브로커 3대를 띄우고 하나씩 멈춰 보는 장애 실습과, DB와 Kafka의 내용이 어긋나지 않게 하는 실습도 있습니다.

- Java 21, Spring Boot 4.2, Spring for Apache Kafka 4.2
- Apache Kafka 4.4 (Docker Compose, KRaft 모드라서 ZooKeeper가 필요 없음)

## 시작하기

JDK 21과 Docker가 필요합니다.

**1. 브로커 실행**

```bash
docker compose up -d --wait
```

**2. 애플리케이션 실행**

```bash
./gradlew bootRun
```

**3. 요청 보내기**

IntelliJ IDEA나 VS Code(REST Client 확장)에서 [`http/kafka-examples.http`](http/kafka-examples.http)를 열고 요청을 하나씩 실행합니다. curl을 써도 됩니다.

```bash
curl -X POST "http://localhost:8080/api/basic?message=hello"
```

애플리케이션 로그에 다음과 같이 나오면 성공입니다.

```text
[basic] 전송 성공: hello (partition=0, offset=0)
[basic] 수신: hello
```

**4. 종료**

```bash
docker compose --profile "*" down
```

데이터를 따로 저장하지 않으므로, 컨테이너를 지우면 토픽과 메시지도 모두 사라집니다.

## 예제 목록

위에서부터 차례로 보는 것을 권합니다. 번호는 `.http` 파일의 요청 번호입니다.
코드는 `src/main/java/com/example/kafka/` 아래 패키지별로 나뉘어 있습니다.

| 번호 | 패키지 | 내용 | 로그에서 확인할 것 |
|---|---|---|---|
| 1 | `basic` | 문자열 보내고 받기 | 전송 결과의 파티션과 오프셋 |
| 2 | `json` | 객체를 JSON으로 주고받기 | 깨진 메시지가 있어도 다음 메시지를 처리함 |
| 3 | `partition` | 키, 파티션, 컨슈머 그룹 | 같은 키는 같은 파티션으로 가고, 두 그룹이 각각 모두 받음 |
| 4 | `header` | 헤더와 메타데이터 | `traceId`, 파티션, 발행 시각 |
| 5 | `batch` | 여러 건을 묶어서 소비 | 12건이 최대 5건씩 나뉨 |
| 6 | `manualack` | 직접 커밋하기 | `nack`한 메시지를 1초 뒤 다시 받음 |
| 7 | `filter` | 조건에 맞는 메시지만 소비 | `제외`와 `수신`의 차이 |
| 8 | `errorhandling` | 블로킹 재시도와 DLT | 3번 시도한 뒤 DLT로 이동 |
| 9 | `errorhandling` | 논블로킹 재시도(`@RetryableTopic`) | 실패한 메시지보다 다음 메시지를 먼저 처리함 |
| 10 | `transaction` | 트랜잭션, exactly-once | 롤백된 메시지는 `read_uncommitted`에서만 보임 |
| 11 | `requestreply` | 요청을 보내고 응답 받기 | HTTP 응답에 처리 결과가 담김 |
| 12 | `seek` | 지난 메시지 다시 읽기 | 같은 오프셋을 다시 받음 |
| 13 | `pause` | 리스너 일시정지와 재개 | 재개하면 쌓인 메시지를 처리함 |
| 14 | `interceptor` | 송수신 시점 가로채기 | 전송 전, 리스너 호출 전후 로그 |
| 15 | `sharegroup` | 큐처럼 메시지 단위로 나눠 처리 | 파티션이 1개인데 `thread`가 여러 개 |
| 16 | `admin` | 토픽 관리, lag 조회 | HTTP 응답 |
| 17 | `streams` | 실시간 필터링과 집계 | 상품별 매출이 누적됨 |
| 18 | `avro` | Avro와 Schema Registry | 아래 [Avro 예제](#avro-예제) 참고 |
| 19 | `metrics` | 처리량, 실패, lag을 Grafana로 보기 | 아래 [모니터링](#모니터링-prometheus와-grafana) 참고 |
| 20 | `logging` | 로그를 Kafka로 모아 Kibana에서 검색 | 아래 [로그 파이프라인](#로그-파이프라인-elk) 참고 |
| 21 | `replication` | 브로커 3대로 복제와 장애 실습 | 아래 [브로커 장애 실습](#브로커-장애-실습-브로커-3대) 참고 |
| 22 | `outbox` | 중복 처리 방지, DB와 함께 쓰기(Outbox) | 아래 [중복 처리와 Outbox 실습](#중복-처리와-outbox-실습) 참고 |
| 23 | `rebalance` | 앱을 늘리고 줄일 때 파티션이 옮겨 가는 과정 | 아래 [리밸런싱 실습](#리밸런싱-실습) 참고 |
| 24 | `tracing` | 요청 하나가 지나간 토픽과 컨슈머를 한 화면에서 보기 | 아래 [분산 추적](#분산-추적-tempo) 참고 |

## 핵심 개념

- **토픽과 파티션:** 토픽은 메시지를 모아 두는 곳이고, 파티션은 토픽을 나눈 단위입니다. **순서는 파티션 안에서만 보장됩니다.**
- **키:** 키가 같으면 같은 파티션에 저장됩니다. 순서를 지켜야 하는 단위(회원 ID, 주문 ID 등)를 키로 씁니다.
- **컨슈머 그룹:** 같은 그룹의 컨슈머는 파티션을 나눠 갖습니다. 그룹이 다르면 같은 메시지를 각자 모두 받습니다.
- **오프셋과 커밋:** 오프셋은 파티션 안에서 메시지의 위치이고, 커밋은 "여기까지 처리했다"는 기록입니다. 소비해도 메시지는 지워지지 않아서 다시 읽을 수 있습니다.
- **중복 처리:** 기본 설정에서는 장애가 나면 같은 메시지를 다시 받을 수 있습니다(at-least-once). 컨슈머는 같은 메시지를 두 번 처리해도 문제가 없게 만들어야 합니다. (22번)

### 무엇을 골라야 할까

| 상황 | 선택 |
|---|---|
| 실패한 메시지 때문에 순서가 바뀌면 안 된다 | 블로킹 재시도 (8번) |
| 실패한 메시지 때문에 처리가 밀리면 안 된다 | 논블로킹 재시도 (9번) |
| 순서가 중요하거나, 여러 서비스가 같은 이벤트를 받아야 한다 | 컨슈머 그룹 (3번) |
| 순서는 상관없고, 작업을 여러 워커가 나눠 처리하면 된다 | Share Group (15번) |
| 여러 팀이 메시지 형식을 공유하고 함께 바꿔 나간다 | Avro + Schema Registry (18번) |
| DB에 저장한 내용을 빠짐없이 Kafka로도 알려야 한다 | Outbox (22번) |

## 설정 구조

[`application.yaml`](src/main/resources/application.yaml)에는 가장 단순한 문자열 설정만 있습니다. 다른 설정이 필요한 예제는 자기 패키지의 `*Config` 클래스에 전용 빈을 둡니다. JSON 설정은 여러 예제가 함께 쓰므로 `common` 패키지에 있습니다.

전용 빈에 붙은 `@Bean(defaultCandidate = false)`는 Spring Boot의 기본 빈을 유지하기 위한 것입니다. 이 설정 없이 `KafkaTemplate`을 등록하면 Spring Boot가 기본 `KafkaTemplate`을 만들지 않습니다.

## Avro 예제

Schema Registry가 필요해서 `avro` 프로필을 켰을 때만 동작합니다.

```bash
docker compose --profile avro up -d --wait
```

```bash
./gradlew bootRun --args='--spring.profiles.active=avro'
```

[`src/main/avro/OrderCreated.avsc`](src/main/avro/OrderCreated.avsc) 스키마로 빌드할 때 Java 클래스가 만들어집니다. 18-2번과 18-3번 요청을 보내면 스키마를 어떻게 바꿔야 기존 메시지와 호환되는지 확인할 수 있습니다.

## 모니터링 (Prometheus와 Grafana)

```bash
docker compose --profile monitoring up -d
```

```bash
./gradlew bootRun
```

[http://localhost:3000/dashboards](http://localhost:3000/dashboards)의 `Kafka 예제` 폴더를 엽니다. 로그인하지 않아도 볼 수 있고, 고치려면 `admin` / `admin`으로 로그인합니다.

| 대시보드 | 볼 수 있는 것 |
|---|---|
| 1. 애플리케이션 | 그룹별 처리 횟수, 처리 시간, 실패 원인, HTTP 요청, 메모리 |
| 2. Kafka | 컨슈머 그룹의 lag, 토픽별 메시지 수, DLT, 알림, 복제 현황 |
| 3. 로그 파이프라인 (ELK) | 로그가 Kafka, Logstash, Elasticsearch를 차례로 지나가는지 (ELK를 켰을 때만) |
| 4. 분산 추적, 5. 추적 자세히 보기 | 요청 하나가 지나간 길 ([분산 추적](#분산-추적-tempo)을 켰을 때만) |

```text
Spring Boot 앱 ──(/actuator/prometheus)──┐
                                         ├─> Prometheus ──> Grafana
Kafka ──> kafka-exporter ────────────────┘
```

알림 규칙은 세 개이고, Kafka 대시보드의 `알림` 칸에 나옵니다. 메일이나 Slack으로 보내지는 않습니다.

| 알림 | 조건 | 직접 확인하려면 |
|---|---|---|
| DLT에 메시지가 들어옴 | 최근 5분 안에 DLT로 들어온 메시지가 있음 | 8번 요청 |
| 컨슈머 그룹이 밀리고 있음 | 10건 넘게 밀린 상태가 1분 동안 계속됨 | 13-1번을 한 번 보내 처리시키고, 13번으로 멈춘 뒤, 13-1번을 11번 이상 보내기 |
| 복제본이 부족함 | 복제가 덜 된 파티션이 30초 동안 계속 있음 | [브로커 장애 실습](#브로커-장애-실습-브로커-3대)에서 브로커를 하나 멈추기 |

> 메시지를 한 번도 처리하지 않은 그룹은 커밋 기록이 없어서 lag이 나오지 않습니다(kafka-exporter의 한계). 그래서 먼저 한 건을 처리시켜야 합니다.

대시보드와 알림 규칙은 [`docker/grafana`](docker/grafana)에 파일로 있습니다. 화면에서 고친 내용은 컨테이너를 지우면 사라지므로, 남기려면 파일을 고쳐야 합니다.

## 로그 파이프라인 (ELK)

앱의 로그를 Kafka에 모았다가 Elasticsearch에 저장하고 Kibana에서 검색합니다. 메모리를 4GB 정도 더 씁니다.

```text
Spring Boot 앱 ──> Kafka (example.logs) ──> Logstash ──> Elasticsearch ──> Kibana
```

```bash
docker compose --profile monitoring --profile elk up -d
```

```bash
./gradlew bootRun --args='--spring.profiles.active=elk'
```

처음에는 Kibana가 뜨는 데 1분쯤 걸립니다. 요청을 몇 개 보낸 뒤 [Kibana의 Discover](http://localhost:5601/app/discover)에서 `Kafka 예제 로그`를 고르고, 검색창에 조건을 넣습니다.

| 찾을 것 | 검색어 |
|---|---|
| 에러 로그 | `log.level: ERROR` |
| 특정 예제의 로그 | `labels.example: "batch"` |
| 특정 예외 | `error.stack_trace: *IllegalStateException*` |

**중간에 Kafka를 두는 이유**는 Logstash나 Elasticsearch가 잠시 멈춰도 로그가 Kafka에 남아 있어서, 다시 켜면 이어서 저장할 수 있기 때문입니다. 직접 확인해 볼 수 있습니다.

1. Logstash를 멈춥니다.

   ```bash
   docker compose --profile elk stop logstash
   ```

2. 요청을 여러 개 보냅니다. ELK 대시보드에서 `밀린 로그`가 늘고, 1분이 지나면 알림이 켜집니다.
3. 다시 켜면 멈춘 위치부터 이어서 읽어 밀린 로그를 저장합니다.

   ```bash
   docker compose --profile elk start logstash
   ```

그래도 로그를 잃을 수 있는 경우가 있습니다.

- **Logstash가 하루 넘게 멈춤:** 로그 토픽은 하루치만 보관하므로 그보다 오래된 로그는 Kafka에서 지워집니다.
- **Logstash가 강제로 종료됨(메모리 부족 등):** 읽었지만 아직 저장하지 못한 로그가 사라질 수 있습니다. 운영에서는 Logstash의 영속 큐(`queue.type: persisted`)로 줄입니다.
- **Kafka가 오래 멈춤:** 앱이 로그를 보내지 못하고 버립니다. 로그 때문에 앱이 멈추는 것을 막기 위해서이며, 콘솔 로그는 그대로 남습니다.

> 인증을 끈 개발용 설정입니다. 내 PC에서만 접속할 수 있게 포트를 `127.0.0.1`에만 열었습니다. 운영에서는 반드시 인증을 켜야 합니다.

## 브로커 장애 실습 (브로커 3대)

운영에서는 브로커가 한 대 멈춰도 계속 쓸 수 있도록 메시지를 여러 브로커에 복제합니다. 브로커를 직접 멈춰 보면서, 언제까지 버티고 언제 메시지를 잃는지 확인합니다.

- **리더와 복제본:** 파티션마다 리더가 하나 있고, 읽기와 쓰기는 리더가 맡습니다. 나머지 브로커는 리더의 데이터를 복사해 둡니다.
- **ISR:** 리더를 잘 따라잡고 있는 복제본의 목록입니다(리더 포함). 리더가 멈추면 여기에 있던 브로커가 새 리더가 됩니다.
- **`min.insync.replicas`:** `acks=all` 전송을 받아 주는 데 필요한 최소 ISR 수입니다. 이 실습에서는 2입니다.

### 준비

기본 구성과 Grafana 포트가 겹치므로 먼저 종료합니다.

```bash
docker compose --profile "*" down
```

```bash
docker compose -f compose.cluster.yaml --profile monitoring up -d --wait
```

```bash
./gradlew bootRun --args='--spring.profiles.active=cluster'
```

21번 요청을 보내면 리더가 1번 브로커(`kafka-1`)이고 ISR이 `[1, 2, 3]`인 것을 볼 수 있습니다. Grafana에서는 [Kafka 대시보드](http://localhost:3000/d/kafka-broker) 맨 아래에 같은 정보가 나옵니다.

### 실습 1. 리더가 멈춰도 계속 동작한다

1. 리더를 멈춥니다.

   ```bash
   docker compose -f compose.cluster.yaml stop kafka-1
   ```

2. 21번을 보내면 리더가 다른 브로커로 바뀌었고 ISR에서 1번이 빠졌습니다. 21-1번으로 메시지를 보내면 그대로 성공하고, 앱 로그에도 `수신`이 나옵니다.
3. 다시 켭니다. 10초쯤 지나면 밀린 데이터를 따라잡고 ISR로 돌아옵니다.

   ```bash
   docker compose -f compose.cluster.yaml start kafka-1
   ```

4. 돌아온 브로커가 바로 리더가 되지는 않습니다. Kafka가 5분마다 확인해서 처음 리더로 되돌리는데, 다음 실습은 `kafka-1`이 리더일 때 시작하므로 지금 되돌립니다.

   ```bash
   docker exec kafka-2 /opt/kafka/bin/kafka-leader-election.sh --bootstrap-server kafka-2:9092 --election-type preferred --all-topic-partitions
   ```

### 실습 2. `acks`에 따라 결과가 다르다

1. 브로커를 2대 멈춥니다.

   ```bash
   docker compose -f compose.cluster.yaml stop kafka-2 kafka-3
   ```

2. 21-1번(`acks=all`), 21-2번(`acks=1`), 21-3번(`acks=0`)을 차례로 보냅니다.
3. 21-4번으로 컨슈머가 읽을 수 있는 메시지를 확인합니다.
4. 다시 켜고, 10초쯤 뒤에 21-4번을 한 번 더 보냅니다.

   ```bash
   docker compose -f compose.cluster.yaml start kafka-2 kafka-3
   ```

| 살아 있는 브로커 | `acks=all` | `acks=1` | `acks=0` |
|---|---|---|---|
| 3대 | 성공 | 성공 | 성공 |
| 2대 | 성공 | 성공 | 성공 |
| 1대 | **실패** (10초 동안 재시도한 뒤 503) | 성공 | 성공 |

- **`acks=all`이 실패하는 것이 정상입니다.** 복제본이 부족해서 안전하게 저장할 수 없다고 알려 주는 것입니다. 앱 로그에 이유인 `NOT_ENOUGH_REPLICAS`가 나옵니다.
- **`acks=1`로 보낸 메시지는 성공했는데도 21-4번에 나오지 않습니다.** 컨슈머는 충분히 복제된 메시지만 읽을 수 있습니다. 브로커를 다시 켜면 복제된 뒤에 나타납니다.
- **`acks=0`의 `offset`은 항상 `-1`입니다.** 응답을 받지 않으므로 저장됐는지 알 수 없습니다.

### 실습 3. 성공했다고 들은 메시지가 사라진다

1. 다시 2대를 멈추고, 21-2번(`acks=1`)으로 메시지를 보냅니다. 성공이라고 나오고, 응답의 `offset`이 이 메시지의 위치입니다.

   ```bash
   docker compose -f compose.cluster.yaml stop kafka-2 kafka-3
   ```

2. 메시지가 복제되기 전에 하나 남은 브로커도 강제로 종료하고, 나머지 2대를 켭니다.

   ```bash
   docker compose -f compose.cluster.yaml kill kafka-1
   ```

   ```bash
   docker compose -f compose.cluster.yaml start kafka-2 kafka-3
   ```

3. 10초쯤 뒤에 21-4번을 보내면 방금 보낸 메시지가 없습니다. 새 리더는 그 메시지를 받은 적이 없기 때문입니다.
4. `kafka-1`을 다시 켜도 돌아오지 않습니다. 새 리더의 데이터에 맞추면서 자기만 갖고 있던 메시지를 지웁니다.

   ```bash
   docker compose -f compose.cluster.yaml start kafka-1
   ```

`acks=all`이었다면 1번에서 실패했을 것이므로, 앱이 알아채고 다시 보낼 수 있습니다. 그래서 잃으면 안 되는 메시지는 **복제본 3개, `min.insync.replicas=2`, `acks=all`** 조합으로 보냅니다.

### 종료

```bash
docker compose -f compose.cluster.yaml --profile "*" down
```

> 1번부터 17번까지의 예제도 `cluster` 프로필에서 그대로 쓸 수 있습니다. Avro와 ELK는 브로커 1대인 기본 구성에서만 동작합니다. 컨트롤러는 1대만 두었으므로 `kafka-controller`는 멈추지 마세요. 운영에서는 컨트롤러도 3대 이상 둡니다.

## 중복 처리와 Outbox 실습

주문을 DB에 저장하고 Kafka에도 알리는 경우를 다룹니다. DB와 Kafka는 하나의 트랜잭션으로 묶을 수 없어서, 그냥 만들면 둘의 내용이 어긋나거나 같은 메시지를 두 번 처리하게 됩니다.

주문 메시지를 두 컨슈머 그룹이 각각 받아 주문 금액의 1%를 포인트로 적립합니다. 한 그룹은 중복을 막지 않고(`naivePoints`), 다른 그룹은 막습니다(`idempotentPoints`).

### 준비

DB로 PostgreSQL을 쓰므로 `outbox` 프로필을 켭니다.

```bash
docker compose --profile outbox up -d --wait
```

```bash
./gradlew bootRun --args='--spring.profiles.active=outbox'
```

요청은 [`http/kafka-examples.http`](http/kafka-examples.http)의 22번입니다. 아래 숫자는 처음부터 순서대로 한 번씩 보냈을 때의 값입니다.

### 실습 1. 주문은 없는데 메시지는 나간다

주문을 저장하고 바로 Kafka로 보낸 뒤, 마지막에 실패하는 상황입니다.

1. 22-1번을 보냅니다. 500 오류가 나고, DB에 저장한 주문은 취소됩니다.
2. 22번으로 확인합니다. **`orders`는 비어 있는데 포인트는 두 그룹 모두 500**입니다. 이미 나간 메시지는 되돌릴 수 없습니다.

커밋한 뒤에 보내도 해결되지 않습니다. 커밋과 전송 사이에 앱이 죽으면 이번에는 주문만 있고 메시지가 없습니다.

### 실습 2. Outbox로 함께 저장한다

메시지를 보내는 대신 `outbox` 테이블에 주문과 같은 트랜잭션으로 저장합니다. 1초마다 이 테이블을 읽어 Kafka로 보내는 일은 [`OutboxPublisher`](src/main/java/com/example/kafka/outbox/OutboxPublisher.java)가 따로 합니다.

1. 22-2번을 보냅니다. 똑같이 실패하지만, 22번으로 보면 주문도 포인트도 늘지 않습니다.
2. 22-3번을 보냅니다. 1초쯤 뒤 22번으로 보면 `orders`에 `order-3`이 있고 포인트는 두 그룹 모두 1000입니다.
3. Kafka를 멈춥니다.

   ```bash
   docker compose stop kafka
   ```

4. 22-4번(바로 보내기)은 5초쯤 뒤 503으로 실패합니다. **Kafka가 멈추면 주문도 받지 못합니다.**
5. 22-5번(Outbox)은 바로 성공합니다. 22번으로 보면 `unsent`가 1입니다.
6. Kafka를 다시 켭니다.

   ```bash
   docker compose start kafka
   ```

7. 잠시 뒤 22번으로 보면 `unsent`가 0이 되고 포인트는 두 그룹 모두 1500입니다. 밀려 있던 메시지가 나간 것입니다.

### 실습 3. 같은 메시지가 두 번 온다

Outbox는 메시지를 잃지 않게 해 주지만 **중복은 막지 못합니다.** 메시지를 보낸 뒤 "보냄"으로 표시하기 전에 앱이 죽으면, 다시 켰을 때 같은 메시지를 또 보냅니다.

1. 22-6번을 보냅니다. `order-3`의 "보냄" 표시를 지워서 위와 같은 상황을 만듭니다.
2. 22번으로 확인합니다. 중복을 막지 않는 그룹은 2000이 되고, **막는 그룹은 1500 그대로**입니다.

중복을 막는 그룹은 처리한 메시지의 번호를 포인트와 같은 트랜잭션으로 저장하고, 이미 있는 번호면 건너뜁니다. ([`PointService`](src/main/java/com/example/kafka/outbox/PointService.java))

### 운영에서 더 챙길 것

- 보낸 메시지와 처리한 번호가 테이블에 계속 쌓이므로, 오래된 것은 주기적으로 지워야 합니다.
- 컨슈머가 DB 오류를 만나면 10번 시도한 뒤 그 메시지를 건너뜁니다. 잃으면 안 되는 메시지는 8번 예제처럼 DLT로 보내세요.
- 테이블을 주기적으로 읽는 대신, DB의 변경 기록을 읽어 Kafka로 보내는 Debezium 같은 도구를 쓰기도 합니다.

## 리밸런싱 실습

같은 그룹의 컨슈머가 늘거나 줄면 Kafka가 파티션을 다시 나눕니다. 이것이 리밸런싱입니다. 앱을 하나 더 띄웠다가 끄면서 파티션이 옮겨 가는 과정을 봅니다.

파티션이 6개인 토픽 하나를 두 그룹이 따로 읽습니다. 그룹마다 파티션을 나누는 방식이 다릅니다.

| 그룹 | 방식 | 컨슈머가 늘거나 줄면 |
|---|---|---|
| `rebalance-classic-group` | `group.protocol=classic` (기본값) | 모두가 **전부 반납**하고 다시 나눠 받음. 그동안 그룹 전체가 멈춤 |
| `rebalance-consumer-group` | `group.protocol=consumer` (Kafka 4.0부터 정식) | **옮길 것만 반납**. 나머지는 계속 처리 |

`classic`도 `CooperativeStickyAssignor`를 쓰면 옮길 것만 반납합니다. 여기서는 기본값끼리 비교합니다.

### 실습 1. 앱을 늘리고 줄인다

준비: `docker compose up -d`와 `./gradlew bootRun`으로 첫 번째 앱을 띄웁니다.

1. 23번으로 담당을 확인합니다. `app-8080`이 파티션 6개를 모두 맡고 있습니다.
2. 새 터미널에서 두 번째 앱을 띄웁니다. 8081은 Schema Registry가 쓰므로 8082를 씁니다.

   ```bash
   ./gradlew bootRun --args='--server.port=8082'
   ```

3. 몇 초 뒤 23번을 다시 보내면 두 앱이 3개씩 맡고 있습니다. 첫 번째 앱의 로그에서 두 방식의 차이가 보입니다. (두 그룹의 순서는 다를 수 있습니다.)

   ```text
   rebalance-classic-group 반납: [0, 1, 2, 3, 4, 5]
   rebalance-classic-group 새로 받음: [0, 1, 2], 현재 담당: [0, 1, 2]
   rebalance-consumer-group 반납: [3, 4, 5]
   rebalance-consumer-group 새로 받음: [], 현재 담당: [0, 1, 2]
   ```

4. 23-1번을 보내면 메시지 6개가 두 앱의 로그에 3개씩 나뉘어 나옵니다.
5. 두 번째 앱을 `Ctrl+C`로 끄고 몇 초 뒤 23번을 보냅니다. `app-8080`이 다시 6개를 모두 맡습니다.

앱이 정상 종료하면 그룹에서 나간다고 알리므로 금방 넘어옵니다. 강제로 죽으면(`kill -9`) 브로커가 알아채는 데 **45초**쯤(두 방식 모두 세션 제한 시간의 기본값) 걸리고, 그동안 그 파티션의 메시지는 밀립니다.

### 실습 2. 처리가 너무 오래 걸리면 쫓겨난다

컨슈머는 `max.poll.interval.ms`(기본값 5분) 안에 다음 메시지를 가지러 와야 합니다. 넘기면 멈춘 것으로 보고 파티션을 다른 컨슈머에게 줍니다. 이 실습에서는 제한을 5초로 줄이고, 같은 메시지라도 앱마다 처음 받을 때만 처리에 8초가 걸리게 했습니다.

두 앱을 모두 띄우고 23-2번을 보냅니다. 메시지 하나가 **세 번** 처리됩니다. (어느 앱이 먼저인지는 다를 수 있습니다.)

| 순서 | 첫 번째 앱 | 두 번째 앱 |
|---|---|---|
| 1 | 처리 시작 | |
| 2 | 5초가 지나 그룹에서 쫓겨남 | 파티션을 받아 **같은 메시지를 처리 시작** |
| 3 | 8초 만에 처리가 끝났지만 커밋하지 못함 (`빼앗김`) | |
| 4 | | 마찬가지로 5초가 지나 쫓겨남 |
| 5 | 파티션을 돌려받아 **또 처리**하고, 이번에는 바로 끝나 커밋 | |
| 6 | | 처리가 끝났지만 커밋하지 못함 (`빼앗김`) |

파티션이 넘어가는 데 몇 초 더 걸릴 수 있어서 로그의 순서는 조금 달라지기도 합니다. `빼앗김` 바로 뒤에 나오는 `반납`은 spring-kafka가 두 메서드를 이어서 부르기 때문입니다.

실제로 처리가 계속 느리면 이 과정이 끝없이 반복됩니다. 한 번에 가져오는 메시지 수(`max.poll.records`)를 줄이거나 `max.poll.interval.ms`를 늘리고, 같은 메시지가 다시 와도 괜찮게 만들어야 합니다. ([중복 처리와 Outbox 실습](#중복-처리와-outbox-실습) 참고)

### 앱을 여러 개 띄우면 달라지는 것

- 메시지를 어느 앱이 처리할지 모르므로, 다른 예제의 로그도 두 앱 중 한쪽에 나옵니다.
- 12번(다시 읽기)과 13번(일시정지)은 요청을 받은 앱에만 적용됩니다.
- 17-2번(매출 조회)은 집계를 맡은 앱에서만 되고, 다른 앱은 503으로 응답합니다.
- Streams 상태 폴더, 트랜잭션 ID, 응답 그룹은 앱마다 달라야 합니다. 이 예제는 포트 번호를 붙여 구분합니다. 서버가 여러 대라면 포트가 같을 수 있으므로 호스트 이름처럼 서버마다 다른 값을 쓰세요.

## 분산 추적 (Tempo)

메시지가 여러 토픽과 컨슈머를 거치면, 로그만 봐서는 어떤 요청에서 시작됐는지 알기 어렵습니다. 분산 추적은 요청마다 번호를 붙여서, 그 요청이 지나간 길을 한 화면에 보여 줍니다.

번호는 Kafka 메시지의 헤더(`traceparent`)에 담겨 전달됩니다. 받는 쪽은 헤더에서 번호를 꺼내 이어서 기록합니다.

```text
Spring Boot 앱 ──(OTLP)──> Tempo ──> Grafana
```

### 실행

```bash
docker compose --profile monitoring --profile tracing up -d --wait
```

```bash
./gradlew bootRun --args='--spring.profiles.active=tracing'
```

24번 요청들을 보내고 몇 초 뒤 [http://localhost:3000/d/kafka-trace](http://localhost:3000/d/kafka-trace)를 엽니다. 요청을 누르면 지나간 길이 나옵니다.

| 요청 | 볼 수 있는 것 |
|---|---|
| 24 (요청-응답) | 요청과 응답이 토픽 두 개를 오가고, HTTP 요청이 그동안 기다림 |
| 24-1 (재시도) | 재시도 토픽 두 개를 차례로 거쳐 DLT로 감. 1초, 2초 기다린 간격도 보임 |
| 24-2 (트랜잭션) | 첫 처리는 실패해서 취소되고, 두 번째에 성공한 것만 다음 컨슈머로 감 |

`send`는 보낸 기록, `process`는 처리한 기록이고, 빨간색은 실패입니다.

### 로그와 함께 보기

추적을 켜면 로그에도 번호가 나옵니다. `[추적 번호-단계 번호]` 형식입니다.

```text
[3a22b9d896d75eb810cbb4ef21547979-a5b850fe0a7d28fc] c.e.kafka.basic.BasicConsumer : [basic] 수신: hello
```

- **로그에서 추적으로:** 앞부분(32자리)을 복사해 [5. 추적 자세히 보기](http://localhost:3000/d/kafka-trace-view) 대시보드의 `추적 번호` 칸에 넣습니다. 번호를 넣기 전에는 빨간 표시가 나오지만 정상입니다.
- **추적에서 로그로:** ELK를 함께 켰다면 Kibana에서 `traceId: "추적 번호"`로 검색합니다. 요청 하나가 남긴 로그만 모아 볼 수 있습니다. 앱은 `--spring.profiles.active=elk,tracing`으로, Docker는 `--profile elk`를 더해 실행합니다.

### 추적이 끊기는 곳

- **Outbox(22번):** 바로 보내면(22-1번) 포인트 적립까지 이어지지만, Outbox(22-3번)는 둘로 끊깁니다. 요청은 DB에 저장하고 끝나며, 나중에 발행기가 새로 시작하기 때문입니다. 이으려면 `traceparent` 값도 Outbox 테이블에 저장했다가 보낼 때 헤더에 넣어야 합니다. 직접 보려면 `outbox,tracing` 프로필을 함께 켜세요.
- **Share Group(15번):** 보낸 기록만 남습니다. 받는 쪽은 spring-kafka가 아직 기록하지 않습니다.
- **Streams(17번):** Streams가 처리한 단계는 나오지 않고, 결과를 받은 컨슈머만 이어집니다. 여러 주문을 모아 집계했다면 마지막 주문에만 이어집니다.

### 운영에서 더 챙길 것

- **일부만 기록합니다.** 여기서는 모든 요청을 기록하지만(`management.tracing.sampling.probability: 1.0`), 요청이 많으면 비용이 커집니다. Spring Boot의 기본값은 10%입니다.
- **추적을 켜면 지표의 이름표가 바뀝니다.** spring-kafka가 `group`, `result`, `exception` 대신 다른 이름을 쓰므로, 그대로 두면 대시보드와 알림이 비게 됩니다. 이 예제는 [`ListenerMetricTags`](src/main/java/com/example/kafka/tracing/ListenerMetricTags.java)에서 같은 이름표를 다시 붙입니다.
- **지표가 조금 달라집니다.** 추적을 켠 동안 깨진 JSON(2-1번)처럼 리스너를 부르기 전에 난 오류는 실패 횟수에 들어가지 않습니다. 배치(5번)는 묶음이 아니라 메시지마다 세고, 처리 시간과 실패는 나오지 않습니다. 논블로킹 재시도(9번)의 실패 원인은 `TimestampedException` 대신 실제로 던진 예외로 나옵니다.

## 테스트

내장 브로커와 메모리 DB를 쓰므로 Docker 없이 실행됩니다.

```bash
./gradlew test
```

PR을 올리거나 `main`에 병합하면 GitHub Actions가 같은 테스트를 자동으로 실행합니다. 실패하면 실행 결과 화면 아래의 `test-report`를 내려받아 어떤 테스트가 왜 실패했는지 볼 수 있습니다.

## Kafka 명령어로 직접 확인하기

토픽 목록:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

토픽에 저장된 메시지 (Ctrl+C로 종료):

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic example.basic --from-beginning
```

컨슈머 그룹의 처리 현황:

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group partition-order-group
```

## 문제 해결

| 증상 | 원인과 해결 |
|---|---|
| `Could not configure topics` 오류와 함께 종료된다 | 브로커에 연결하지 못했습니다. `docker compose ps`로 `kafka`가 `healthy`인지 확인하세요. |
| `Cannot find a Java installation ... matching ... languageVersion=21` | JDK 21이 없습니다. 설치하거나 `build.gradle`의 `languageVersion`을 21보다 높은 설치된 버전으로 바꾸세요. |
| `Connection to localhost:5432 refused` 오류와 함께 종료된다 | `outbox` 프로필은 PostgreSQL이 필요합니다. `docker compose --profile outbox up -d --wait`로 띄우세요. |
| 9092나 5432 포트를 이미 쓰고 있다 | 다른 Kafka나 PostgreSQL이 실행 중인지 확인하세요. |
| Grafana에서 `앱 상태`가 `중지`로 나온다 | 앱이 8080 포트에서 실행 중인지 확인하세요. Linux에서는 방화벽이 컨테이너에서 오는 접속을 막고 있을 수도 있습니다. |
| Grafana에서 Logstash와 Elasticsearch가 `중지`로 나온다 | `elk` 프로필을 켜지 않았다면 정상입니다. |
| `분산 추적` 대시보드에 요청이 없다 | 앱을 `tracing` 프로필로 실행했는지 확인하고, 몇 초 뒤 새로고침하세요. |
| Kibana에 로그가 없다 | 앱을 `elk` 프로필로 실행했는지, 화면 오른쪽 위의 조회 기간이 맞는지 확인하세요. |
| `container name "/grafana" is already in use` 오류가 난다 | 기본 구성과 브로커 3대 구성을 함께 띄울 수 없습니다. 먼저 띄운 쪽을 `down`으로 종료하세요. |
| 15번에서 스레드 하나만 처리한다 | 앱을 시작한 직후라 다른 컨슈머가 아직 합류하지 않았습니다. 잠시 뒤 다시 보내세요. |
| 2-1번, 9번, 10-2번, 22-4번에서 `ERROR` 로그가 나온다 | 실패 상황을 일부러 만드는 예제라서 정상입니다. |
