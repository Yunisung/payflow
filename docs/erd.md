# docs/erd.md

## 1. 문서 목적

이 문서는 PayFlow의 데이터 모델을 설명하기 위한 ERD 문서입니다.  
PayFlow는 결제 승인, 결제 취소, 원장 기록, 정산 처리라는 핵심 도메인을 중심으로 설계되었으며, PostgreSQL은 이 흐름의 최종 상태를 보관하는 Source of Truth 역할을 맡습니다. 즉, Redis는 빠른 중복 요청 방지를 위한 보조 계층이고, Kafka는 후속 처리를 분리하기 위한 이벤트 계층이며, 실제 비즈니스 상태와 관계는 PostgreSQL의 테이블 구조로 표현됩니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html) [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)

이 문서의 목적은 단순히 테이블 이름을 정리하는 것이 아니라, **각 테이블이 어떤 도메인 책임을 가지는지**, **어떤 관계로 연결되는지**, **API와 이벤트 흐름이 어떤 데이터 모델 위에서 동작하는지**를 일관된 구조로 설명하는 데 있습니다.

---

## 2. 데이터 모델 설계 방향

PayFlow의 데이터 모델은 기술 중심이 아니라 도메인 중심으로 설계합니다.  
핵심은 “결제가 승인되었다”, “취소되었다”, “원장에 기록되었다”, “정산 대상이 되었다” 같은 비즈니스 사건을 데이터로 추적할 수 있어야 한다는 점입니다. 그래서 테이블도 단순 CRUD 용도가 아니라, 결제 상태 전이와 후속 처리를 설명할 수 있는 구조로 나눕니다.

이 모델은 다음 원칙을 따릅니다.

첫째, 결제의 현재 상태는 `payments` 테이블이 대표합니다.  
둘째, 취소는 원본 결제에 종속된 별도 이력으로 관리합니다.  
셋째, 원장 기록은 승인/취소 흐름과 분리된 회계성 이력으로 남깁니다.  
넷째, 정산은 승인과 다른 시간축과 상태 전이를 가지므로 독립 테이블로 분리합니다.  
다섯째, 멱등성은 Redis를 우선 사용하되, 필요 시 PostgreSQL에서도 추적 가능한 구조를 둡니다.

이렇게 하면 API 문서에서 설명한 요청/응답, 이벤트 문서에서 정의한 `payments.approved` / `payments.cancelled`, 아키텍처 문서에서 설명한 서비스 책임이 모두 같은 데이터 모델 위에서 자연스럽게 연결됩니다.

---

## 3. 전체 엔터티 관계

PayFlow의 핵심 관계는 “결제 하나를 중심으로 취소, 원장, 정산이 연결된다”는 구조입니다.

```mermaid
erDiagram
    PAYMENTS ||--o{ PAYMENT_CANCELLATIONS : has
    PAYMENTS ||--o{ LEDGER_ENTRIES : creates
    PAYMENTS ||--o{ SETTLEMENTS : schedules
    PAYMENTS ||--o{ IDEMPOTENCY_KEYS : tracks

    PAYMENTS {
        bigint id PK
        varchar payment_id UK
        varchar order_id UK
        varchar user_id
        varchar merchant_id
        numeric amount
        varchar currency
        varchar method
        varchar status
        varchar idempotency_key
        timestamp approved_at
        timestamp cancelled_at
        timestamp created_at
        timestamp updated_at
    }

    PAYMENT_CANCELLATIONS {
        bigint id PK
        varchar cancel_id UK
        bigint payment_pk FK
        varchar payment_id
        numeric cancel_amount
        varchar currency
        varchar reason
        varchar status
        timestamp cancelled_at
        timestamp created_at
        timestamp updated_at
    }

    LEDGER_ENTRIES {
        bigint id PK
        varchar ledger_entry_id UK
        bigint payment_pk FK
        varchar payment_id
        varchar entry_type
        numeric amount
        varchar currency
        varchar direction
        varchar status
        varchar event_id
        timestamp occurred_at
        timestamp created_at
    }

    SETTLEMENTS {
        bigint id PK
        varchar settlement_id UK
        bigint payment_pk FK
        varchar payment_id
        numeric amount
        varchar currency
        varchar status
        timestamp scheduled_for
        timestamp processed_at
        timestamp created_at
        timestamp updated_at
    }

    IDEMPOTENCY_KEYS {
        bigint id PK
        varchar operation_type
        varchar idempotency_key
        varchar request_hash
        varchar resource_type
        varchar resource_id
        varchar status
        timestamp expires_at
        timestamp created_at
        timestamp updated_at
    }
```

이 ERD는 PayFlow의 전체 흐름을 가장 직접적으로 보여줍니다.  
`payments`가 중심 엔터티이고, 하나의 결제는 여러 취소 이력, 여러 원장 기록, 하나 이상의 정산 이력과 연결될 수 있습니다. `idempotency_keys`는 승인·취소 요청의 중복 처리를 추적하기 위한 보조 테이블로, Redis 기반 처리 방식을 보완하거나 영속 추적이 필요할 때 사용할 수 있습니다. PostgreSQL은 이러한 관계를 제약 조건과 키 관계로 보장하는 최종 저장소입니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

---

## 4. 핵심 테이블 요약

| 테이블 | 역할 | 주 사용 서비스 |
|---|---|---|
| `payments` | 결제 승인 상태의 기준 테이블 | `payment-service` |
| `payment_cancellations` | 취소 이력 테이블 | `payment-service` |
| `ledger_entries` | 승인/취소에 대한 원장 기록 | `ledger-service` |
| `settlements` | 정산 대상 및 정산 상태 관리 | `settlement-service` |
| `idempotency_keys` | 멱등 요청 추적용 보조 테이블 | `payment-service` |

이 구조는 “승인 API 하나로 끝나는 시스템”이 아니라, 결제 이후의 회계성 이력과 정산 상태까지 추적 가능한 구조라는 점을 보여줍니다.

---

## 5. 테이블 상세 정의

## 5.1 `payments`

`payments`는 PayFlow의 중심 테이블입니다.  
결제 승인 요청이 정상 처리되면 이 테이블에 레코드가 생성되며, 현재 결제 상태를 대표합니다. API 문서의 `POST /api/v1/payments/approve`, `GET /api/v1/payments/{paymentId}`는 결국 이 테이블을 기준으로 동작합니다.

### 역할
- 결제 기본 정보 저장
- 현재 결제 상태 저장
- 승인 시각, 취소 시각 추적
- 후속 서비스의 기준 데이터 제공

### 컬럼 예시

| 컬럼명 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `id` | `bigserial` | PK | 내부 PK |
| `payment_id` | `varchar(50)` | UK, NOT NULL | 외부 노출용 결제 식별자 |
| `order_id` | `varchar(100)` | UK, NOT NULL | 주문 식별자 |
| `user_id` | `varchar(50)` | NOT NULL | 사용자 식별자 |
| `merchant_id` | `varchar(50)` | NULL | 가맹점 식별자 |
| `amount` | `numeric(18,2)` | NOT NULL | 결제 금액 |
| `currency` | `varchar(10)` | NOT NULL | 통화 코드 |
| `method` | `varchar(30)` | NOT NULL | 결제 수단 |
| `status` | `varchar(20)` | NOT NULL | `PENDING`, `APPROVED`, `CANCELLED`, `FAILED` |
| `idempotency_key` | `varchar(255)` | NULL | 승인 요청의 멱등 키 |
| `approved_at` | `timestamp` | NULL | 승인 완료 시각 |
| `cancelled_at` | `timestamp` | NULL | 최종 취소 시각 |
| `created_at` | `timestamp` | NOT NULL | 생성 시각 |
| `updated_at` | `timestamp` | NOT NULL | 수정 시각 |

### 설계 포인트

- `payment_id`는 외부 API와 이벤트에서 공통 식별자로 사용됩니다.
- `order_id`는 비즈니스 기준 중복 방지와 조회 편의를 위해 unique 후보가 됩니다.
- `status`는 API 문서와 동일하게 `PENDING`, `APPROVED`, `CANCELLED`, `FAILED`를 사용합니다.
- `idempotency_key`는 승인 요청 기준 추적값이며, 실제 빠른 중복 처리는 Redis에서 수행하더라도 DB에 남겨두면 감사 추적에 도움이 됩니다.
- PostgreSQL의 unique constraint는 데이터 무결성을 보장하는 중요한 장치입니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

---

## 5.2 `payment_cancellations`

`payment_cancellations`는 결제 취소 이력을 저장하는 테이블입니다.  
취소는 단순히 `payments.status = CANCELLED`로 끝내기보다, 왜 취소되었는지와 얼마가 취소되었는지를 별도 이력으로 남겨야 실제 도메인 설명력이 높아집니다.

### 역할
- 취소 요청 이력 저장
- 취소 사유와 취소 금액 기록
- 부분 취소 확장 가능성 확보
- `payments.cancelled` 이벤트의 근거 데이터 제공

### 컬럼 예시

| 컬럼명 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `id` | `bigserial` | PK | 내부 PK |
| `cancel_id` | `varchar(50)` | UK, NOT NULL | 외부 노출용 취소 식별자 |
| `payment_pk` | `bigint` | FK, NOT NULL | `payments.id` 참조 |
| `payment_id` | `varchar(50)` | NOT NULL | 외부 조회용 결제 식별자 |
| `cancel_amount` | `numeric(18,2)` | NOT NULL | 취소 금액 |
| `currency` | `varchar(10)` | NOT NULL | 통화 코드 |
| `reason` | `varchar(100)` | NOT NULL | 취소 사유 |
| `status` | `varchar(20)` | NOT NULL | `CANCELLED`, `FAILED` 등 |
| `cancelled_at` | `timestamp` | NOT NULL | 취소 완료 시각 |
| `created_at` | `timestamp` | NOT NULL | 생성 시각 |
| `updated_at` | `timestamp` | NOT NULL | 수정 시각 |

### 설계 포인트

- 하나의 결제는 여러 취소 이력을 가질 수 있도록 1:N 구조를 가집니다.
- 초기 MVP에서는 전체 취소만 사용하더라도, 부분 취소 확장을 고려해 별도 테이블로 분리하는 편이 자연스럽습니다.
- 이벤트 문서의 `payments.cancelled`는 이 테이블의 데이터와 직접 연결됩니다.

---

## 5.3 `ledger_entries`

`ledger_entries`는 승인/취소에 대한 회계성 이력을 저장하는 테이블입니다.  
이 테이블은 `ledger-service`가 Kafka 이벤트를 소비한 뒤 생성하는 데이터로, “API 요청이 들어와 DB 하나 바꿨다” 수준을 넘어서 후속 도메인 처리까지 설계했다는 점을 보여줍니다. Kafka는 producer와 consumer를 분리하고 이벤트를 내구성 있게 저장하므로, 이런 후속 기록 구조를 설명하는 데 적합합니다. [Source](https://kafka.apache.org/intro)

### 역할
- 승인/취소에 따른 원장 기록 저장
- 이벤트 소비 결과의 영속화
- 재처리/감사 추적 근거 제공

### 컬럼 예시

| 컬럼명 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `id` | `bigserial` | PK | 내부 PK |
| `ledger_entry_id` | `varchar(50)` | UK, NOT NULL | 원장 엔트리 식별자 |
| `payment_pk` | `bigint` | FK, NOT NULL | `payments.id` 참조 |
| `payment_id` | `varchar(50)` | NOT NULL | 외부 식별자 |
| `entry_type` | `varchar(30)` | NOT NULL | `APPROVAL`, `CANCELLATION` |
| `amount` | `numeric(18,2)` | NOT NULL | 반영 금액 |
| `currency` | `varchar(10)` | NOT NULL | 통화 코드 |
| `direction` | `varchar(10)` | NOT NULL | `DEBIT`, `CREDIT` |
| `status` | `varchar(20)` | NOT NULL | `RECORDED`, `FAILED` |
| `event_id` | `varchar(100)` | NULL | Kafka 이벤트 식별자 |
| `occurred_at` | `timestamp` | NOT NULL | 비즈니스 발생 시각 |
| `created_at` | `timestamp` | NOT NULL | 생성 시각 |

### 설계 포인트

- `event_id`를 저장해두면 같은 이벤트 재처리 여부를 판단하는 데 도움이 됩니다.
- `payment-service`와 직접 같은 트랜잭션을 공유하지 않고, Kafka 기반 후속 처리 결과를 따로 저장합니다.
- 이벤트 소비자가 중복 실행될 수 있다는 점을 고려해 `event_id` 또는 `(payment_id, entry_type)` 조합에 대한 제약 전략을 둘 수 있습니다.

---

## 5.4 `settlements`

`settlements`는 정산 대상과 정산 상태를 관리하는 테이블입니다.  
PayFlow에서 정산은 승인 직후 즉시 끝나는 동작이 아니라, 별도의 서비스와 상태 전이를 갖는 흐름입니다. 그래서 `payments`와 분리된 독립 테이블로 관리합니다.

### 역할
- 정산 대상 생성
- 정산 상태 전이 관리
- 정산 실행 결과 저장
- `settlements.scheduled`, `settlements.completed` 이벤트의 근거 데이터 제공

### 컬럼 예시

| 컬럼명 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `id` | `bigserial` | PK | 내부 PK |
| `settlement_id` | `varchar(50)` | UK, NOT NULL | 정산 식별자 |
| `payment_pk` | `bigint` | FK, NOT NULL | `payments.id` 참조 |
| `payment_id` | `varchar(50)` | NOT NULL | 외부 식별자 |
| `amount` | `numeric(18,2)` | NOT NULL | 정산 금액 |
| `currency` | `varchar(10)` | NOT NULL | 통화 코드 |
| `status` | `varchar(20)` | NOT NULL | `READY`, `PROCESSING`, `COMPLETED`, `FAILED` |
| `scheduled_for` | `timestamp` | NULL | 정산 예정 시각 |
| `processed_at` | `timestamp` | NULL | 정산 완료 또는 실패 시각 |
| `created_at` | `timestamp` | NOT NULL | 생성 시각 |
| `updated_at` | `timestamp` | NOT NULL | 수정 시각 |

### 설계 포인트

- 상태값은 API 문서와 동일하게 `READY`, `PROCESSING`, `COMPLETED`, `FAILED`를 사용합니다.
- 정산은 승인과 다른 생명주기를 갖기 때문에 분리된 상태 모델이 필요합니다.
- 하나의 결제에 대해 여러 정산 레코드가 필요할 수 있도록 확장 가능한 구조를 취합니다.

---

## 5.5 `idempotency_keys`

`idempotency_keys`는 승인/취소 요청의 멱등성 추적을 보조하는 테이블입니다.  
PayFlow의 1차 중복 방지는 Redis에서 수행하지만, 장기 추적이나 DB 중심 검증이 필요하면 PostgreSQL에도 멱등성 정보를 남길 수 있습니다. Stripe는 동일한 idempotency key로 같은 요청을 안전하게 재시도할 수 있어야 하며, 동일 키에 다른 파라미터가 들어오면 오류를 반환해야 한다고 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

### 역할
- 멱등 요청의 영속 추적
- 동일 키 재사용 시 요청 본문 비교
- 처리 상태(`PROCESSING`, `COMPLETED`, `FAILED`) 관리
- Redis 기반 처리의 보완 장치

### 컬럼 예시

| 컬럼명 | 타입 | 제약 | 설명 |
|---|---|---|---|
| `id` | `bigserial` | PK | 내부 PK |
| `operation_type` | `varchar(30)` | NOT NULL | `PAYMENT_APPROVE`, `PAYMENT_CANCEL` |
| `idempotency_key` | `varchar(255)` | NOT NULL | 멱등 키 |
| `request_hash` | `varchar(255)` | NOT NULL | 요청 본문 해시 |
| `resource_type` | `varchar(30)` | NULL | 연결된 리소스 유형 |
| `resource_id` | `varchar(50)` | NULL | 연결된 리소스 식별자 |
| `status` | `varchar(20)` | NOT NULL | `PROCESSING`, `COMPLETED`, `FAILED` |
| `expires_at` | `timestamp` | NULL | 만료 시각 |
| `created_at` | `timestamp` | NOT NULL | 생성 시각 |
| `updated_at` | `timestamp` | NOT NULL | 수정 시각 |

### 권장 제약

- `unique (operation_type, idempotency_key)`
- 필요 시 `request_hash` 검증 로직 추가

### 설계 포인트

- Redis만으로도 멱등성 처리는 가능하지만, 포트폴리오에서는 “빠른 보호 장치”와 “영속 추적”을 분리해 설명하면 구조가 더 설득력 있어집니다.
- `request_hash`를 저장하면 같은 키에 다른 요청 본문이 들어온 경우 충돌을 설명하기 쉽습니다.
- PostgreSQL 제약 조건은 이런 충돌을 시스템적으로 방지하는 데 도움이 됩니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

---

## 6. 관계 정의

## 6.1 `payments` ↔ `payment_cancellations`

- 관계: 1 : N
- 의미: 하나의 결제는 여러 취소 이력을 가질 수 있음
- 이유: 초기에는 단일 취소만 사용하더라도, 부분 취소나 재시도 이력 확장을 고려하면 별도 이력 테이블이 적합함

## 6.2 `payments` ↔ `ledger_entries`

- 관계: 1 : N
- 의미: 하나의 결제는 승인/취소에 따라 여러 원장 기록을 가질 수 있음
- 이유: 승인과 취소는 서로 다른 회계성 사건이며, 이벤트 소비 결과를 분리해서 저장해야 함

## 6.3 `payments` ↔ `settlements`

- 관계: 1 : N
- 의미: 하나의 결제는 하나 이상의 정산 레코드와 연결될 수 있음
- 이유: 정산은 결제 이후 별도의 시간축과 상태 전이를 가지는 흐름이기 때문

## 6.4 `payments` ↔ `idempotency_keys`

- 관계: 1 : N
- 의미: 하나의 결제는 승인 요청, 취소 요청 등 여러 멱등성 기록과 연결될 수 있음
- 이유: 멱등성은 요청 단위 개념이므로, 리소스보다 더 세분화된 단위로 관리됨

---

## 7. 상태값 정리

PayFlow의 상태값은 API 문서와 이벤트 문서, 데이터 모델 사이에서 동일하게 유지되어야 합니다.  
ERD 문서에서도 이 상태값을 같은 용어로 정리해야 전체 문서 톤이 흔들리지 않습니다.

### 7.1 Payment Status

| 상태값 | 의미 |
|---|---|
| `PENDING` | 승인 전 대기 상태 |
| `APPROVED` | 승인 완료 |
| `CANCELLED` | 취소 완료 |
| `FAILED` | 승인 또는 처리 실패 |

### 7.2 Cancellation Status

| 상태값 | 의미 |
|---|---|
| `CANCELLED` | 취소 완료 |
| `FAILED` | 취소 실패 |

### 7.3 Ledger Status

| 상태값 | 의미 |
|---|---|
| `RECORDED` | 원장 기록 완료 |
| `FAILED` | 원장 기록 실패 |

### 7.4 Settlement Status

| 상태값 | 의미 |
|---|---|
| `READY` | 정산 대상 생성 완료 |
| `PROCESSING` | 정산 처리 중 |
| `COMPLETED` | 정산 완료 |
| `FAILED` | 정산 실패 |

### 7.5 Idempotency Status

| 상태값 | 의미 |
|---|---|
| `PROCESSING` | 요청 처리 중 |
| `COMPLETED` | 처리 완료 |
| `FAILED` | 처리 실패 |

---

## 8. 권장 인덱스와 제약 조건

PostgreSQL은 제약 조건을 통해 데이터 무결성을 보장할 수 있으며, PayFlow는 이 특성을 적극적으로 활용합니다. unique constraint와 외래 키는 중복·참조 무결성 문제를 줄이는 기본 장치입니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

### 권장 Unique 제약

- `payments.payment_id`
- `payments.order_id`
- `payment_cancellations.cancel_id`
- `ledger_entries.ledger_entry_id`
- `settlements.settlement_id`
- `idempotency_keys (operation_type, idempotency_key)`

### 권장 FK 제약

- `payment_cancellations.payment_pk -> payments.id`
- `ledger_entries.payment_pk -> payments.id`
- `settlements.payment_pk -> payments.id`

### 권장 인덱스

- `payments(order_id)`
- `payments(user_id, created_at)`
- `payment_cancellations(payment_id)`
- `ledger_entries(payment_id, entry_type)`
- `settlements(status, scheduled_for)`
- `idempotency_keys(idempotency_key, operation_type)`

이 인덱스들은 조회와 운영성 모두를 고려한 기본 제안입니다.

---

## 9. Redis와 ERD의 관계

Redis는 PayFlow 아키텍처에서 중요하지만, 이 ERD의 핵심 엔터티로 직접 포함되지는 않습니다.  
이유는 Redis가 관계형 비즈니스 상태의 최종 저장소가 아니라, `Idempotency-Key`를 빠르게 확인하고 TTL 기반으로 중복 요청을 차단하는 보조 계층이기 때문입니다. Redis는 멱등성 구현과 임시 상태 관리에 유용하며, PayFlow에서는 승인/취소 API의 안전성을 높이는 역할로 설명됩니다. [Source](https://redis.io/blog/what-is-idempotency-in-redis/) [Source](https://docs.stripe.com/api/idempotent_requests)

즉, ERD는 PostgreSQL 중심으로 작성하고, Redis는 아키텍처 문서에서 “관계형 모델 바깥의 보조 계층”으로 설명하는 편이 더 일관됩니다.

---

## 10. 이벤트와 테이블의 연결

PayFlow의 이벤트는 추상적인 메시지가 아니라, 실제 테이블 변경과 연결됩니다.  
Kafka는 이벤트를 발행하고 저장하며 소비자가 이를 독립적으로 읽을 수 있게 하므로, API와 DB 사이에 후속 처리 계층을 만드는 데 적합합니다. [Source](https://kafka.apache.org/intro)

| 이벤트 | 기준 테이블 | 후속 반영 테이블 |
|---|---|---|
| `payments.approved` | `payments` | `ledger_entries`, `settlements` |
| `payments.cancelled` | `payment_cancellations` + `payments` | `ledger_entries`, `settlements` |
| `settlements.scheduled` | `settlements` | 확장 소비자 |
| `settlements.completed` | `settlements` | 확장 소비자 |

이 표를 통해 이벤트 문서와 ERD 문서가 같은 흐름을 설명하고 있음을 보여줄 수 있습니다.

---

## 11. API와 테이블의 연결

REST API 역시 결국 특정 테이블의 생성, 수정, 조회와 연결됩니다.

| API | 주요 테이블 | 설명 |
|---|---|---|
| `POST /api/v1/payments/approve` | `payments`, `idempotency_keys` | 승인 생성 및 멱등성 추적 |
| `POST /api/v1/payments/{paymentId}/cancel` | `payment_cancellations`, `payments`, `idempotency_keys` | 취소 이력 저장 및 상태 변경 |
| `GET /api/v1/payments/{paymentId}` | `payments` | 결제 단건 조회 |
| `GET /api/v1/settlements` | `settlements` | 정산 상태 조회 |
| `POST /api/v1/settlements/run` | `settlements` | 정산 상태 전이 및 처리 |

이 표는 API 문서와 데이터 모델을 연결하는 핵심 기준입니다.

---

## 12. 예시 DDL 스케치

아래 스케치는 실제 운영용 최종 DDL이라기보다, PayFlow의 구조를 빠르게 이해하기 위한 예시입니다.

```sql
create table payments (
    id bigserial primary key,
    payment_id varchar(50) not null unique,
    order_id varchar(100) not null unique,
    user_id varchar(50) not null,
    merchant_id varchar(50),
    amount numeric(18,2) not null,
    currency varchar(10) not null,
    method varchar(30) not null,
    status varchar(20) not null,
    idempotency_key varchar(255),
    approved_at timestamp,
    cancelled_at timestamp,
    created_at timestamp not null default current_timestamp,
    updated_at timestamp not null default current_timestamp
);

create table payment_cancellations (
    id bigserial primary key,
    cancel_id varchar(50) not null unique,
    payment_pk bigint not null references payments(id),
    payment_id varchar(50) not null,
    cancel_amount numeric(18,2) not null,
    currency varchar(10) not null,
    reason varchar(100) not null,
    status varchar(20) not null,
    cancelled_at timestamp not null,
    created_at timestamp not null default current_timestamp,
    updated_at timestamp not null default current_timestamp
);

create table ledger_entries (
    id bigserial primary key,
    ledger_entry_id varchar(50) not null unique,
    payment_pk bigint not null references payments(id),
    payment_id varchar(50) not null,
    entry_type varchar(30) not null,
    amount numeric(18,2) not null,
    currency varchar(10) not null,
    direction varchar(10) not null,
    status varchar(20) not null,
    event_id varchar(100),
    occurred_at timestamp not null,
    created_at timestamp not null default current_timestamp
);

create table settlements (
    id bigserial primary key,
    settlement_id varchar(50) not null unique,
    payment_pk bigint not null references payments(id),
    payment_id varchar(50) not null,
    amount numeric(18,2) not null,
    currency varchar(10) not null,
    status varchar(20) not null,
    scheduled_for timestamp,
    processed_at timestamp,
    created_at timestamp not null default current_timestamp,
    updated_at timestamp not null default current_timestamp
);

create table idempotency_keys (
    id bigserial primary key,
    operation_type varchar(30) not null,
    idempotency_key varchar(255) not null,
    request_hash varchar(255) not null,
    resource_type varchar(30),
    resource_id varchar(50),
    status varchar(20) not null,
    expires_at timestamp,
    created_at timestamp not null default current_timestamp,
    updated_at timestamp not null default current_timestamp,
    unique(operation_type, idempotency_key)
);
```

PostgreSQL의 제약 조건과 unique 키는 이러한 데이터 모델의 정합성을 보장하는 핵심 수단입니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

---

## 13. 다른 문서와의 연결

이 문서는 데이터 모델을 중심으로 설명하며, 다른 문서와 다음처럼 연결됩니다.

- `README.md`: 프로젝트 전체 구조와 핵심 메시지
- `docs/architecture.md`: 서비스, Redis, Kafka, PostgreSQL의 역할 분리
- `docs/event-spec.md`: 어떤 이벤트가 어떤 테이블 변경을 유발하는지 설명
- `docs/api-spec.md`: 어떤 API가 어떤 테이블을 생성·조회·수정하는지 설명
- `docs/failure-scenarios.md`: 중복 요청, 상태 충돌, 정산 실패 대응 설명
- `docs/local-run.md`: 실제 DB 실행과 검증 방법 설명

즉, README가 프로젝트의 큰 그림을 보여준다면, 이 ERD 문서는 그 그림을 실제 데이터 구조로 내려서 설명하는 역할을 합니다.

---

## 14. 한 문장 요약

PayFlow의 ERD는 `payments`를 중심으로 `payment_cancellations`, `ledger_entries`, `settlements`, `idempotency_keys`를 연결하여 결제 승인, 취소, 원장 기록, 정산 처리, 멱등 요청 추적을 PostgreSQL 위에서 일관되게 표현한 데이터 모델이며, Redis는 빠른 중복 방지 보조 계층, Kafka는 후속 처리 연결 계층으로 분리해 설명하는 구조입니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html) [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)
