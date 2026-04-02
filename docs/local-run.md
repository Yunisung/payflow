# docs/local-run.md

## 1. 문서 목적

이 문서는 PayFlow를 로컬 환경에서 실행하고 검증하기 위한 가이드입니다.  
PayFlow는 결제 승인, 결제 취소, 원장 기록, 정산 처리라는 핵심 도메인을 중심으로 설계되었고, 로컬 실행 역시 이 흐름이 그대로 드러나도록 구성합니다. PostgreSQL은 최종 상태를 저장하는 Source of Truth이고, Redis는 `Idempotency-Key` 기반 중복 요청 방지를 위한 보조 계층이며, Kafka는 승인 이후 원장과 정산 흐름을 비동기로 분리하는 이벤트 계층입니다. Docker Compose는 이런 다중 서비스 환경을 하나의 YAML로 정의하고 함께 실행·중지·상태 확인할 수 있게 해주므로, PayFlow의 로컬 실행 방식과 잘 맞습니다. [Source](https://docs.docker.com/compose/) [Source](https://kafka.apache.org/intro) [Source](https://docs.stripe.com/api/idempotent_requests)

이 문서의 목적은 단순히 “프로젝트가 켜진다”를 보여주는 것이 아니라, **결제 API → 멱등성 확인 → DB 저장 → Kafka 이벤트 → 원장/정산 후속 처리**라는 전체 흐름을 로컬에서 실제로 확인할 수 있게 만드는 데 있습니다.

---

## 2. 로컬 실행 철학

PayFlow의 로컬 실행 방식은 README와 architecture 문서의 방향을 그대로 따릅니다.  
즉, 핵심 비즈니스 로직은 Spring Boot 애플리케이션으로 실행하고, PostgreSQL·Redis·Kafka 같은 인프라는 Docker Compose로 표준화합니다. 이렇게 하면 애플리케이션 디버깅은 로컬 IDE에서 편하게 하고, 인프라는 누구나 같은 방식으로 띄울 수 있습니다. Docker Compose는 다중 컨테이너 애플리케이션의 전체 스택을 한 번에 관리하도록 설계되어 있으며, 서비스 시작·중지·로그 확인·상태 조회 같은 전체 수명 주기 명령을 제공합니다. [Source](https://docs.docker.com/compose/)

또한 PayFlow는 결제 도메인의 특성상 “한 번 실행된다”보다 “같은 요청이 두 번 들어와도 안전하다”가 중요합니다. 그래서 로컬 검증에서도 단순 승인 성공만 보는 것이 아니라, 같은 `Idempotency-Key`로 재요청했을 때 동일 결과가 재사용되는지까지 확인해야 합니다. Stripe 역시 생성/수정 계열 요청에서 idempotency key를 사용해 네트워크 오류 상황에서도 같은 작업이 두 번 수행되지 않도록 하는 방식을 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 3. 로컬 아키텍처 개요

PayFlow의 로컬 구조는 아래와 같습니다.

```mermaid
flowchart LR
    Client[Client / curl / Postman]

    subgraph App[Spring Boot Services]
        PS[payment-service :8080]
        LS[ledger-service :8081]
        SS[settlement-service :8082]
    end

    subgraph Infra[Docker Compose Infrastructure]
        PG[(PostgreSQL)]
        RD[(Redis)]
        KF[(Kafka)]
    end

    Client --> PS
    PS --> PG
    PS --> RD
    PS --> KF

    KF --> LS
    KF --> SS

    LS --> PG
    SS --> PG
```

이 구조는 문서 전체에서 설명한 역할 분리를 그대로 반영합니다.  
`payment-service`는 동기 요청을 처리하고, PostgreSQL에 결제 상태를 저장하고, Redis로 멱등성을 확인한 다음, Kafka에 이벤트를 발행합니다. `ledger-service`와 `settlement-service`는 그 이벤트를 소비해 각자의 후속 작업을 수행합니다. Kafka는 이벤트를 publish/subscribe하고 내구성 있게 저장하므로, 로컬에서도 단순 API 데모를 넘어 이벤트 기반 구조를 함께 검증할 수 있습니다. [Source](https://kafka.apache.org/intro)

---

## 4. 실행 방식

PayFlow는 로컬에서 두 가지 방식으로 실행할 수 있습니다.

### 4.1 방식 A: 인프라는 Docker Compose, 애플리케이션은 로컬 실행

이 방식은 가장 권장되는 개발 모드입니다.  
PostgreSQL, Redis, Kafka는 Docker Compose로 띄우고, `payment-service`, `ledger-service`, `settlement-service`는 IDE 또는 Gradle `bootRun`으로 직접 실행합니다. 이 방식은 디버깅이 쉽고, 로그를 서비스별로 보기 편하며, 개발 중 코드 변경 반영이 빠릅니다. [Source](https://docs.docker.com/compose/)

### 4.2 방식 B: 전체를 Docker Compose로 실행

이 방식은 데모, 재현성 확인, 환경 전달에 적합합니다.  
애플리케이션까지 모두 컨테이너로 올리면 “내 PC에서만 되는 프로젝트”가 아니라 “같은 구성으로 어디서든 재현 가능한 프로젝트”라는 점을 보여줄 수 있습니다. README의 Quick Start가 빠른 실행을 보여주는 역할이라면, 이 문서는 그 구조를 더 자세히 설명합니다. [Source](https://docs.docker.com/compose/)

이 문서에서는 먼저 **방식 A**를 기준으로 설명하고, 마지막에 **방식 B** 예시를 덧붙입니다.

---

## 5. 사전 준비

로컬 실행 전 아래 항목이 준비되어 있어야 합니다.

### 필수 도구
- Java 21
- Gradle Wrapper 사용 가능 환경
- Docker
- Docker Compose Plugin
- Git

### 선택 도구
- Postman 또는 Insomnia
- `psql`
- `redis-cli`
- Kafka CLI
- `kubectl`
- `kind` 또는 `k3d`

### 버전 확인 예시

```bash
java -version
docker --version
docker compose version
git --version
```

이 문서는 Java 21 + Spring Boot + PostgreSQL + Redis + Kafka + Docker Compose 기준으로 작성되어 있습니다. Docker Compose는 개발·테스트·CI 등 여러 환경에서 동일하게 다중 서비스를 관리할 수 있는 도구이며, PayFlow의 로컬 검증 목적과 잘 맞습니다. [Source](https://docs.docker.com/compose/)

---

## 6. 예상 디렉터리 구조

아래 명령은 README의 프로젝트 구조 섹션과 같은 흐름을 전제로 합니다.

```text
payflow/
├── README.md
├── docker-compose.yml
├── .env
├── docs/
│   ├── architecture.md
│   ├── event-spec.md
│   ├── api-spec.md
│   ├── erd.md
│   ├── failure-scenarios.md
│   └── local-run.md
├── payment-service/
├── ledger-service/
├── settlement-service/
├── k8s/
└── scripts/
```

실제 디렉터리 이름이 조금 다르더라도, 로컬 실행 원리는 동일합니다. 중요한 것은 `payment-service`, `ledger-service`, `settlement-service`가 서로 어떤 책임을 가지고, 어떤 인프라에 연결되는지를 일관되게 유지하는 것입니다.

---

## 7. 환경 변수 예시

PayFlow는 로컬 환경에서도 서비스 간 연결 정보가 분리되어야 하므로, `.env` 또는 각 서비스별 `application-local.yml`로 설정을 관리하는 것이 좋습니다. Kubernetes 역시 Secret과 ConfigMap을 통해 설정과 민감 정보를 분리하는 방향을 권장하며, 로컬에서도 같은 사고방식을 유지하는 것이 자연스럽습니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 7.1 `.env` 예시

```dotenv
POSTGRES_DB=payflow
POSTGRES_USER=payflow
POSTGRES_PASSWORD=payflow

POSTGRES_HOST=localhost
POSTGRES_PORT=5432

REDIS_HOST=localhost
REDIS_PORT=6379

KAFKA_BOOTSTRAP_SERVERS=localhost:9092

PAYMENT_SERVICE_PORT=8080
LEDGER_SERVICE_PORT=8081
SETTLEMENT_SERVICE_PORT=8082
```

### 7.2 `payment-service` 설정 예시

```yaml
server:
  port: 8080

spring:
  datasource:
    url: jdbc:postgresql://${POSTGRES_HOST:localhost}:${POSTGRES_PORT:5432}/${POSTGRES_DB:payflow}
    username: ${POSTGRES_USER:payflow}
    password: ${POSTGRES_PASSWORD:payflow}
  data:
    redis:
      host: ${REDIS_HOST:localhost}
      port: ${REDIS_PORT:6379}
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}

management:
  endpoints:
    web:
      exposure:
        include: health,info
```

### 7.3 `ledger-service` / `settlement-service` 설정 예시

```yaml
server:
  port: 8081 # settlement-service는 8082

spring:
  datasource:
    url: jdbc:postgresql://${POSTGRES_HOST:localhost}:${POSTGRES_PORT:5432}/${POSTGRES_DB:payflow}
    username: ${POSTGRES_USER:payflow}
    password: ${POSTGRES_PASSWORD:payflow}
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}

management:
  endpoints:
    web:
      exposure:
        include: health,info
```

---

## 8. Docker Compose 예시

### 8.1 인프라 전용 Compose 예시

아래 예시는 PostgreSQL, Redis, Kafka만 먼저 띄우는 개발용 구성을 보여줍니다.

```yaml
version: "3.9"

services:
  postgres:
    image: postgres:16
    container_name: payflow-postgres
    environment:
      POSTGRES_DB: payflow
      POSTGRES_USER: payflow
      POSTGRES_PASSWORD: payflow
    ports:
      - "5432:5432"
    volumes:
      - payflow-postgres-data:/var/lib/postgresql/data

  redis:
    image: redis:7
    container_name: payflow-redis
    ports:
      - "6379:6379"

  kafka:
    image: bitnami/kafka:latest
    container_name: payflow-kafka
    environment:
      KAFKA_CFG_NODE_ID: 0
      KAFKA_CFG_PROCESS_ROLES: controller,broker
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: "true"
    ports:
      - "9092:9092"

volumes:
  payflow-postgres-data:
```

Docker Compose는 서비스, 네트워크, 볼륨을 하나의 YAML에서 관리하고, 단일 명령으로 스택 전체를 시작할 수 있게 해줍니다. PayFlow의 로컬 개발 환경을 표준화하는 데 가장 적합한 방식입니다. [Source](https://docs.docker.com/compose/)

---

## 9. 실행 절차

## 9.1 저장소 진입

```bash
git clone <repository-url>
cd payflow
```

## 9.2 인프라 기동

```bash
docker compose up -d postgres redis kafka
```

### 상태 확인

```bash
docker compose ps
```

정상이라면 PostgreSQL, Redis, Kafka 컨테이너가 `Up` 상태로 보입니다.

### 로그 확인

```bash
docker compose logs -f postgres
docker compose logs -f redis
docker compose logs -f kafka
```

Compose는 실행 중인 서비스의 상태 조회와 로그 스트리밍을 제공하므로, 로컬 디버깅에 매우 유리합니다. [Source](https://docs.docker.com/compose/)

---

## 9.3 애플리케이션 실행

새 터미널을 3개 열어 각각 실행합니다.

### `payment-service`

```bash
./gradlew :payment-service:bootRun
```

### `ledger-service`

```bash
./gradlew :ledger-service:bootRun
```

### `settlement-service`

```bash
./gradlew :settlement-service:bootRun
```

실행이 끝나면 다음 포트가 열려 있어야 합니다.

- `payment-service` → `8080`
- `ledger-service` → `8081`
- `settlement-service` → `8082`

---

## 10. 헬스 체크

애플리케이션이 뜬 뒤 가장 먼저 해야 할 일은 헬스 체크입니다.  
Kubernetes도 readiness/liveness 개념을 통해 준비되지 않은 컨테이너를 트래픽에서 제외하고, 실패한 컨테이너를 다시 시작합니다. 로컬에서도 같은 습관으로 각 서비스가 실제로 준비되었는지 먼저 보는 것이 좋습니다. [Source](https://kubernetes.io/docs/concepts/overview/)

```bash
curl http://localhost:8080/actuator/health
curl http://localhost:8081/actuator/health
curl http://localhost:8082/actuator/health
```

정상 응답 예시는 다음과 같습니다.

```json
{"status":"UP"}
```

---

## 11. 데이터베이스 초기 확인

PostgreSQL이 올라왔으면 기본 연결이 되는지 먼저 확인합니다.

```bash
docker exec -it payflow-postgres psql -U payflow -d payflow
```

들어간 뒤 기본 확인 예시:

```sql
\dt
select now();
```

만약 Flyway나 schema.sql을 사용한다면, 아래 테이블이 생성되어 있어야 합니다.

- `payments`
- `payment_cancellations`
- `ledger_entries`
- `settlements`
- `idempotency_keys`

PostgreSQL은 primary key, unique constraint, foreign key로 데이터 무결성을 보장하는 최종 저장소이므로, 로컬 검증에서도 테이블 생성과 제약 조건 상태 확인이 중요합니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

---

## 12. Redis 확인

Redis는 PayFlow에서 범용 캐시보다 `Idempotency-Key` 보호 장치로 쓰입니다.  
따라서 로컬 실행에서도 Redis가 단순히 떠 있는지만 보는 것이 아니라, 승인 API 호출 후 실제로 멱등 키가 기록되는지 확인해야 합니다. Stripe의 idempotency 원칙은 같은 키로 재시도해도 동일 작업이 두 번 실행되지 않아야 한다는 점에 있습니다. [Source](https://docs.stripe.com/api/idempotent_requests)

```bash
docker exec -it payflow-redis redis-cli
```

기본 확인:

```bash
PING
```

정상 응답:

```bash
PONG
```

나중에 승인 요청 후 아래처럼 조회할 수 있습니다.

```bash
KEYS *
GET idem:approve:pay-approve-001
```

실제 키 이름은 구현 방식에 따라 다를 수 있지만, 의미는 동일합니다.  
즉, 같은 승인 요청을 다시 받았을 때 이전 결과를 재사용할 수 있어야 합니다.

---

## 13. Kafka 확인

Kafka는 PayFlow에서 승인 이후 후속 처리를 분리하는 이벤트 허브입니다.  
Kafka는 이벤트를 publish/subscribe하고, 내구성 있게 저장하며, 소비자가 다시 읽을 수 있게 합니다. 같은 key를 가진 이벤트는 같은 partition에 기록되어 순서 보장에도 유리합니다. 로컬에서는 이 구조가 실제로 동작하는지 확인하는 것이 중요합니다. [Source](https://kafka.apache.org/intro)

컨테이너 내부 접속 예시:

```bash
docker exec -it payflow-kafka bash
```

토픽 목록 확인 예시:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

자동 생성이 꺼져 있다면 수동 생성 예시:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic payments.approved \
  --partitions 1 \
  --replication-factor 1
```

추가 토픽 예시:

- `payments.cancelled`
- `settlements.scheduled`
- `settlements.completed`

---

## 14. 첫 번째 검증: 결제 승인

이제 PayFlow의 핵심 흐름을 검증합니다.  
첫 번째 검증은 `payment-service`로 승인 요청을 보내고, PostgreSQL 저장, Redis 멱등성 기록, Kafka 이벤트 발행, 후속 서비스 반응을 순서대로 확인하는 것입니다.

### 승인 요청

```bash
curl -X POST http://localhost:8080/api/v1/payments/approve \
  -H "Content-Type: application/json" \
  -H "Accept: application/json" \
  -H "Idempotency-Key: pay-approve-001" \
  -H "X-Trace-Id: tr_local_approve_001" \
  -d '{
    "orderId": "ORD-20260402-0001",
    "userId": "USER-1001",
    "amount": 129000,
    "currency": "KRW",
    "method": "CARD",
    "merchantId": "MRC-001",
    "description": "PayFlow local run test"
  }'
```

예상 응답 예시:

```json
{
  "success": true,
  "traceId": "tr_local_approve_001",
  "data": {
    "paymentId": "pay_001",
    "orderId": "ORD-20260402-0001",
    "userId": "USER-1001",
    "amount": 129000,
    "currency": "KRW",
    "method": "CARD",
    "status": "APPROVED",
    "approvedAt": "2026-04-02T10:15:29Z",
    "idempotencyKey": "pay-approve-001"
  }
}
```

---

## 15. 승인 결과 검증

## 15.1 PostgreSQL에서 결제 확인

```bash
docker exec -it payflow-postgres psql -U payflow -d payflow
```

```sql
select payment_id, order_id, amount, currency, status, approved_at
from payments
order by id desc
limit 5;
```

예상 상태는 `APPROVED`입니다.

---

## 15.2 Redis에서 멱등 키 확인

```bash
docker exec -it payflow-redis redis-cli
```

```bash
GET idem:approve:pay-approve-001
```

실제 저장 포맷은 구현에 따라 다르더라도, 최소한 다음 정보 중 일부가 확인되면 좋습니다.

- 처리 상태 (`PROCESSING`, `COMPLETED`)
- `paymentId`
- 응답 스냅샷 또는 참조값
- TTL

---

## 15.3 Kafka 이벤트 확인

Kafka consumer 로그나 CLI로 `payments.approved` 이벤트를 확인합니다.

예시:

```bash
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic payments.approved \
  --from-beginning
```

Kafka의 핵심은 producer와 consumer가 느슨하게 분리되어 있고, 토픽에 저장된 이벤트를 다시 읽을 수 있다는 점입니다. 로컬에서도 이 구조를 직접 확인하면 architecture 문서와 event-spec 문서가 실제로 연결됩니다. [Source](https://kafka.apache.org/intro)

---

## 15.4 후속 서비스 DB 반영 확인

### 원장 확인

```sql
select ledger_entry_id, payment_id, entry_type, amount, currency, status
from ledger_entries
order by id desc
limit 5;
```

예상 상태는 `RECORDED`입니다.

### 정산 확인

```sql
select settlement_id, payment_id, amount, currency, status, scheduled_for
from settlements
order by id desc
limit 5;
```

예상 상태는 `READY` 또는 구현에 따라 `PROCESSING/COMPLETED`일 수 있습니다.

---

## 16. 두 번째 검증: 동일 `Idempotency-Key` 재요청

PayFlow 로컬 검증에서 가장 중요한 테스트 중 하나입니다.  
Stripe는 같은 idempotency key로 요청을 재시도하면 최초 결과와 동일한 상태 코드와 응답을 반환해야 한다고 설명합니다. 따라서 승인 성공만 보는 것이 아니라, 같은 요청을 다시 보내도 중복 결제가 생기지 않는지까지 확인해야 합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

아래 명령을 그대로 한 번 더 실행합니다.

```bash
curl -X POST http://localhost:8080/api/v1/payments/approve \
  -H "Content-Type: application/json" \
  -H "Accept: application/json" \
  -H "Idempotency-Key: pay-approve-001" \
  -H "X-Trace-Id: tr_local_approve_002" \
  -d '{
    "orderId": "ORD-20260402-0001",
    "userId": "USER-1001",
    "amount": 129000,
    "currency": "KRW",
    "method": "CARD",
    "merchantId": "MRC-001",
    "description": "PayFlow local run test"
  }'
```

검증 포인트는 다음과 같습니다.

- PostgreSQL에 `payments` 레코드가 하나만 존재하는지
- Redis 멱등 키가 이미 처리 완료 상태인지
- 응답이 신규 생성이 아니라 기존 결과 재사용인지

---

## 17. 세 번째 검증: 동일 키 + 다른 요청 본문 충돌

failure-scenarios 문서와 API 문서 흐름에 맞추려면, 같은 키를 다른 요청에 재사용했을 때 충돌을 확인해야 합니다. Stripe도 동일 키에 다른 파라미터가 들어오면 오류로 처리한다고 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

```bash
curl -X POST http://localhost:8080/api/v1/payments/approve \
  -H "Content-Type: application/json" \
  -H "Accept: application/json" \
  -H "Idempotency-Key: pay-approve-001" \
  -H "X-Trace-Id: tr_local_approve_003" \
  -d '{
    "orderId": "ORD-20260402-9999",
    "userId": "USER-1001",
    "amount": 999999,
    "currency": "KRW",
    "method": "CARD",
    "merchantId": "MRC-001",
    "description": "Different payload with same key"
  }'
```

예상 결과:

- `409 Conflict`
- 같은 키를 다른 요청 본문으로 재사용했다는 오류 메시지
- 신규 결제 레코드는 생성되지 않음

---

## 18. 네 번째 검증: 결제 취소

이제 승인된 결제를 취소해 API, 이벤트, 데이터 모델이 일관되게 연결되는지 확인합니다.

```bash
curl -X POST http://localhost:8080/api/v1/payments/pay_001/cancel \
  -H "Content-Type: application/json" \
  -H "Accept: application/json" \
  -H "Idempotency-Key: pay-cancel-001" \
  -H "X-Trace-Id: tr_local_cancel_001" \
  -d '{
    "reason": "USER_REQUEST",
    "cancelAmount": 129000,
    "requestedBy": "USER"
  }'
```

예상 결과:

- `payments.status = CANCELLED`
- `payment_cancellations` 레코드 생성
- `payments.cancelled` 이벤트 발행
- `ledger_entries`에 취소 반영
- `settlements`에 보정 또는 제외 반영

---

## 19. 다섯 번째 검증: 정산 조회와 실행

정산은 PayFlow에서 승인 이후 별도 상태 전이를 가지는 흐름입니다.  
따라서 로컬에서도 단순 승인만 보고 끝내지 말고, 정산 상태 조회와 실행까지 확인해야 전체 도메인 흐름이 완성됩니다.

### 정산 조회

```bash
curl http://localhost:8082/api/v1/settlements
```

### 정산 실행

```bash
curl -X POST http://localhost:8082/api/v1/settlements/run \
  -H "Content-Type: application/json" \
  -H "Accept: application/json" \
  -d '{
    "requestedBy": "SYSTEM",
    "limit": 100,
    "dryRun": false
  }'
```

실행 후 다시 조회하여 상태가 `READY -> PROCESSING -> COMPLETED` 또는 실패 시 `FAILED`로 전이되는지 확인합니다.

---

## 20. 로그 확인 포인트

PayFlow의 로컬 실행에서는 각 서비스 로그를 보는 습관이 중요합니다.  
이 문서는 failure-scenarios 문서와 연결되므로, 단순 성공 로그보다 “어디서 실패했는지”를 빠르게 찾는 지점을 함께 정리합니다.

### `payment-service`
- 요청 수신 로그
- `Idempotency-Key` 확인 로그
- PostgreSQL 저장 로그
- Kafka 발행 로그

### `ledger-service`
- `payments.approved`, `payments.cancelled` 소비 로그
- 원장 기록 생성 로그
- 중복 소비 방지 로그

### `settlement-service`
- 승인 이벤트 소비 로그
- 정산 대상 생성 로그
- 정산 실행 상태 전이 로그

### Docker Compose 로그

```bash
docker compose logs -f
```

또는 서비스별:

```bash
docker compose logs -f postgres
docker compose logs -f redis
docker compose logs -f kafka
```

---

## 21. 방식 B: 전체 컨테이너 실행 예시

필요하다면 애플리케이션까지 모두 Compose에 포함할 수 있습니다.

```yaml
version: "3.9"

services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_DB: payflow
      POSTGRES_USER: payflow
      POSTGRES_PASSWORD: payflow
    ports:
      - "5432:5432"

  redis:
    image: redis:7
    ports:
      - "6379:6379"

  kafka:
    image: bitnami/kafka:latest
    environment:
      KAFKA_CFG_NODE_ID: 0
      KAFKA_CFG_PROCESS_ROLES: controller,broker
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CFG_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_CFG_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: 0@kafka:9093
      KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: "true"
    ports:
      - "9092:9092"

  payment-service:
    build: ./payment-service
    depends_on:
      - postgres
      - redis
      - kafka
    ports:
      - "8080:8080"

  ledger-service:
    build: ./ledger-service
    depends_on:
      - postgres
      - kafka
    ports:
      - "8081:8081"

  settlement-service:
    build: ./settlement-service
    depends_on:
      - postgres
      - kafka
    ports:
      - "8082:8082"
```

이 방식은 실행 재현성을 강조하기 좋고, README의 Quick Start를 더 강하게 뒷받침해줍니다. Docker Compose는 전체 애플리케이션 스택을 하나의 구성을 통해 시작·중지·재빌드·로그 확인할 수 있으므로, 포트폴리오 시연에도 적합합니다. [Source](https://docs.docker.com/compose/)

---

## 22. 종료와 정리

## 22.1 애플리케이션 종료
실행 중인 Gradle 프로세스를 각각 `Ctrl + C`로 종료합니다.

## 22.2 인프라 종료

```bash
docker compose down
```

## 22.3 볼륨까지 초기화

```bash
docker compose down -v
```

볼륨을 함께 지우면 PostgreSQL 데이터가 초기화되므로, 처음부터 다시 검증할 때 유용합니다.

---

## 23. 장애 발생 시 빠른 점검 순서

이 문서는 failure-scenarios 문서와 직접 연결되므로, 문제가 생겼을 때의 점검 순서도 함께 정리합니다.

### 23.1 승인 API가 실패할 때
1. `payment-service` 로그 확인
2. `Idempotency-Key`가 중복인지 확인
3. PostgreSQL 연결 상태 확인
4. Redis 연결 상태 확인
5. 같은 요청을 같은 키로 재시도할 수 있는지 확인

### 23.2 승인 응답은 성공했는데 후속 처리가 안 될 때
1. Kafka 토픽에 이벤트가 발행되었는지 확인
2. `ledger-service`, `settlement-service` 로그 확인
3. `ledger_entries`, `settlements` 테이블 조회
4. consumer 지연 또는 다운 여부 확인

### 23.3 취소가 반영되지 않을 때
1. `payments.status` 확인
2. `payment_cancellations` 생성 여부 확인
3. `payments.cancelled` 이벤트 확인
4. 후속 원장/정산 반영 여부 확인

### 23.4 전체가 안 뜰 때
1. `docker compose ps`
2. `docker compose logs`
3. 포트 충돌 여부 확인
4. `.env` 값 확인
5. 애플리케이션별 `application-local.yml` 확인

---

## 24. 자주 발생하는 문제와 해결 방법

## 24.1 5432, 6379, 9092 포트 충돌

### 증상
컨테이너가 뜨지 않거나 포트 바인딩 실패 메시지가 보입니다.

### 해결
- 이미 실행 중인 로컬 PostgreSQL/Redis/Kafka 종료
- 또는 Compose 포트 변경

```bash
lsof -i :5432
lsof -i :6379
lsof -i :9092
```

---

## 24.2 Kafka는 떠 있는데 이벤트가 소비되지 않음

### 증상
승인은 되었지만 `ledger_entries` 또는 `settlements`가 비어 있습니다.

### 해결
- 토픽 존재 여부 확인
- consumer 로그 확인
- `bootstrap-servers` 설정 확인
- event key/serializer 설정 확인

Kafka는 이벤트를 내구성 있게 저장하고 소비자가 다시 읽을 수 있게 하므로, 대부분의 경우 원인은 “이벤트 유실”보다 “소비 설정 문제”일 가능성이 큽니다. [Source](https://kafka.apache.org/intro)

---

## 24.3 같은 요청을 다시 보냈는데 결과가 다름

### 증상
같은 `Idempotency-Key`인데 새로운 결제가 생성되거나, 응답이 달라집니다.

### 해결
- Redis 저장 포맷 확인
- 멱등 키 만료(TTL) 설정 확인
- 동일 본문인지 확인
- DB unique constraint 확인

Stripe는 같은 키 재사용 시 동일 결과를 반환해야 하며, 다른 파라미터가 들어오면 오류로 처리해야 한다고 설명합니다. 이 규칙과 다르게 동작한다면 멱등성 구현을 먼저 점검해야 합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 24.4 DB는 저장됐는데 응답이 실패함

### 증상
클라이언트는 오류를 받았지만, DB에는 승인 데이터가 남아 있습니다.

### 해결
- 같은 `Idempotency-Key`로 재호출
- 기존 결과 재사용 여부 확인
- 응답 실패와 저장 실패를 구분해서 로그 분석

이 시나리오는 failure-scenarios 문서에서 설명한 대표적인 “응답 손실” 사례와 연결됩니다.

---

## 25. 선택 사항: 로컬 Kubernetes 검증

PayFlow의 기본 로컬 실행은 Docker Compose 중심이지만, Kubernetes 확장 구조를 확인하고 싶다면 `kind` 또는 `k3d` 같은 로컬 클러스터를 사용할 수 있습니다. Kubernetes는 self-healing, service discovery, load balancing, rollout/rollback, readiness/liveness probe, Secret/ConfigMap 기반 설정 분리를 제공하므로, PayFlow를 운영 가능한 형태로 확장해 보는 데 적합합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 예시 흐름

```bash
kubectl apply -f k8s/
kubectl get pods
kubectl get svc
kubectl rollout status deployment/payment-service
```

검증 포인트는 다음과 같습니다.

- Pod가 정상적으로 Ready 되는지
- 잘못된 설정 시 rollout이 실패하는지
- readiness probe 실패 시 트래픽에서 제외되는지
- 재배포와 롤백이 가능한지

이 섹션은 README와 architecture 문서에서 말한 “운영 시야”를 로컬에서도 간단히 확인하기 위한 선택 가이드입니다.

---

## 26. 문서 간 연결

이 문서는 다른 문서와 함께 읽을 때 가장 의미가 큽니다.

- `README.md`: 프로젝트 개요와 Quick Start
- `docs/architecture.md`: 로컬 실행 구조가 전체 아키텍처 안에서 어디에 위치하는지 설명
- `docs/event-spec.md`: 승인/취소 시 어떤 Kafka 이벤트가 발생하는지 설명
- `docs/api-spec.md`: 어떤 요청을 어떤 형식으로 보내야 하는지 설명
- `docs/erd.md`: 각 API와 이벤트가 어떤 테이블에 반영되는지 설명
- `docs/failure-scenarios.md`: 로컬에서 어떤 실패를 어떻게 해석하고 복구할지 설명

즉, README가 프로젝트의 첫인상을 주고, architecture 문서가 구조를 설명한다면, 이 문서는 그 구조를 내 로컬 환경에서 실제로 확인하는 실행 가이드 역할을 합니다.

---

## 27. 한 문장 요약

PayFlow의 로컬 실행 가이드는 Docker Compose로 PostgreSQL·Redis·Kafka를 표준화해 띄우고, Spring Boot 기반 `payment-service`, `ledger-service`, `settlement-service`를 연결하여 결제 승인, 멱등성 검증, Kafka 이벤트 발행, 원장 기록, 정산 상태 전이까지 README와 architecture 문서에서 설명한 전체 흐름을 로컬에서 직접 검증할 수 있도록 정리한 문서입니다. [Source](https://docs.docker.com/compose/) [Source](https://kafka.apache.org/intro) [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kubernetes.io/docs/concepts/overview/)
