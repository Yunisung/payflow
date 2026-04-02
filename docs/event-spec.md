# docs/event-spec.md

## 1. 문서 목적

이 문서는 PayFlow에서 사용하는 이벤트의 역할과 구조를 정의하기 위한 이벤트 명세 문서입니다.  
PayFlow는 결제 승인 자체는 `payment-service`에서 안전하게 처리하고, 그 이후의 원장 기록과 정산 준비 같은 후속 작업은 Kafka 이벤트를 통해 비동기로 분리합니다. 이 방식은 결제 API의 책임을 단순하게 유지하면서도, 서비스 간 결합도를 낮추고 확장 가능한 구조를 만드는 데 목적이 있습니다. Kafka는 이벤트를 publish/subscribe하고, 내구성 있게 저장하며, producer와 consumer를 느슨하게 분리하는 플랫폼이라는 점에서 이러한 구조를 설명하기에 적합합니다. [Source](https://kafka.apache.org/intro)

이 문서의 목적은 단순히 이벤트 이름을 나열하는 것이 아니라, **왜 이 이벤트가 필요한지**, **각 이벤트가 어떤 비즈니스 의미를 가지는지**, **어떤 페이로드 구조로 전달되는지**, **중복·재시도·버전 변경을 어떻게 다룰지**를 한 번에 정리하는 데 있습니다.

---

## 2. 이벤트 설계 배경

PayFlow의 핵심 도메인은 결제 승인, 결제 취소, 원장 기록, 정산 처리입니다.  
이 중에서 사용자 응답과 직접 연결되는 핵심 요청은 `payment-service`가 동기적으로 처리하고, 원장 기록과 정산 준비는 Kafka를 통해 후속 처리합니다. 이렇게 나누면 결제 승인 API는 빠르고 단순한 책임을 유지할 수 있고, 후속 서비스는 각자의 책임에 집중할 수 있습니다. Kafka는 이벤트 스트림을 내구성 있게 저장하고, producer와 consumer를 분리하여 비동기 아키텍처와 마이크로서비스의 기반이 될 수 있습니다. [Source](https://kafka.apache.org/intro)

또한 PayFlow는 결제 도메인 특성상 중복 요청 방지가 중요하므로, 이벤트 명세에서도 요청의 원인을 추적할 수 있도록 `paymentId`, `idempotencyKey`, `traceId` 같은 식별 정보를 함께 관리합니다. 클라이언트 재시도 상황에서 같은 요청이 두 번 처리되지 않도록 하는 멱등성 패턴은 결제 시스템에서 매우 중요하며, Stripe 역시 동일한 요청 재시도 시 같은 결과를 반환하는 `Idempotency-Key` 사용을 권장합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 3. 이벤트 설계 원칙

### 3.1 도메인 사건을 기준으로 정의한다

이벤트는 기술적인 동작이 아니라, 비즈니스에서 실제로 의미 있는 사건을 기준으로 정의합니다.  
예를 들어 “DB 저장 완료” 같은 내부 구현 관점이 아니라, “결제가 승인되었다”, “결제가 취소되었다”, “정산이 스케줄되었다”처럼 도메인에서 설명 가능한 이름을 사용합니다.

### 3.2 API 응답과 후속 처리를 분리한다

결제 승인 응답은 `payment-service`가 책임지고, 이후 원장 기록과 정산 준비는 이벤트 기반으로 분리합니다.  
이 구조는 API 응답 지연을 줄이고, 후속 소비자 추가도 쉽게 만듭니다. Kafka는 producer와 consumer가 서로를 알 필요 없이 동작할 수 있도록 설계되어 있기 때문에 이런 분리 구조에 적합합니다. [Source](https://kafka.apache.org/intro)

### 3.3 이벤트는 재처리를 고려해 설계한다

Kafka는 이벤트를 토픽에 내구성 있게 저장하고, 같은 이벤트를 다시 읽을 수 있도록 지원합니다.  
따라서 이벤트 페이로드는 “한 번만 소비된다”는 가정이 아니라, “재처리될 수 있다”는 전제 위에서 설계합니다. 이 때문에 각 이벤트는 식별자와 발생 시각, 버전, 원본 요청 식별 값을 포함합니다. [Source](https://kafka.apache.org/intro)

### 3.4 같은 비즈니스 단위는 같은 키로 묶는다

Kafka에서는 같은 key를 가진 이벤트가 같은 partition에 기록되고, 해당 partition 안에서는 기록 순서가 유지됩니다.  
PayFlow는 이 특성을 활용해 `paymentId` 기준 이벤트 순서를 유지하고, 동일 결제 건에 대한 승인·취소 이벤트가 서로 뒤엉키지 않도록 설계합니다. [Source](https://kafka.apache.org/intro)

---

## 4. 이벤트 흐름 요약

PayFlow의 이벤트 흐름은 “결제 승인 이후 후속 처리를 분리한다”는 한 문장으로 요약할 수 있습니다.

1. 클라이언트가 결제 승인 요청을 보냅니다.  
2. `payment-service`가 `Idempotency-Key`를 확인하고 PostgreSQL에 결제 상태를 저장합니다.  
3. 결제가 승인되면 `payments.approved` 이벤트를 발행합니다.  
4. `ledger-service`는 이 이벤트를 소비해 원장 이력을 기록합니다.  
5. `settlement-service`는 이 이벤트를 소비해 정산 대상을 준비하거나 상태를 생성합니다.  
6. 이후 필요하면 정산 처리 결과도 별도 이벤트로 발행할 수 있습니다.

이 방식은 결제 승인 자체는 안전하게 완료하면서도, 이후 처리 흐름은 비동기로 확장 가능한 구조를 제공합니다. [Source](https://kafka.apache.org/intro) [Source](https://docs.stripe.com/api/idempotent_requests)

```mermaid
flowchart LR
    A[Client] --> B[payment-service]
    B --> C[(PostgreSQL)]
    B --> D[(Redis)]
    B --> E[payments.approved]
    E --> F[ledger-service]
    E --> G[settlement-service]
    F --> C
    G --> C
```

---

## 5. 토픽 구성

PayFlow는 현재 포트폴리오 설명에 필요한 범위 안에서, 너무 많은 토픽으로 쪼개기보다 도메인 흐름이 보이도록 최소한의 토픽 구성을 사용합니다.

| Topic | 설명 | Producer | Consumer |
|---|---|---|---|
| `payments.approved` | 결제 승인 완료 이벤트 | `payment-service` | `ledger-service`, `settlement-service` |
| `payments.cancelled` | 결제 취소 완료 이벤트 | `payment-service` | `ledger-service`, `settlement-service` |
| `settlements.scheduled` | 정산 대상 생성 또는 정산 준비 완료 이벤트 | `settlement-service` | 확장 소비자 또는 내부 처리 |
| `settlements.completed` | 정산 완료 이벤트 | `settlement-service` | 확장 소비자 또는 내부 처리 |

Kafka의 토픽은 여러 producer와 여러 consumer가 사용할 수 있고, 소비 후 즉시 사라지는 전통적인 큐와 달리 일정 기간 보관되므로, PayFlow는 이벤트를 후속 처리와 재검증의 기준점으로 활용할 수 있습니다. [Source](https://kafka.apache.org/intro)

---

## 6. 공통 이벤트 구조

PayFlow의 이벤트는 Kafka의 기본 개념인 **key, value, timestamp, headers**를 기준으로 정리합니다. Kafka는 이벤트가 key, value, timestamp, optional metadata headers를 가질 수 있다고 설명하며, 같은 key를 가진 이벤트의 순서를 partition 단위로 보장합니다. [Source](https://kafka.apache.org/intro)

### 6.1 Kafka Message Key

- 결제 관련 이벤트: `paymentId`
- 정산 관련 이벤트: `settlementId`

이렇게 키를 선택하는 이유는 같은 결제 또는 같은 정산 건에 속한 이벤트가 동일한 partition에 기록되도록 하여, 순서 보장을 최대한 활용하기 위해서입니다. [Source](https://kafka.apache.org/intro)

### 6.2 Headers

PayFlow는 이벤트 검색과 운영 추적 편의를 위해 다음 헤더를 권장합니다.

| Header | 설명 |
|---|---|
| `eventType` | 이벤트 타입 이름 |
| `eventVersion` | 이벤트 버전 |
| `sourceService` | 이벤트 발행 서비스 |
| `traceId` | 요청 추적용 식별자 |
| `idempotencyKey` | 원본 승인 요청의 멱등 키 |
| `occurredAt` | 이벤트 발생 시각 |

Kafka는 이벤트에 optional metadata headers를 함께 담을 수 있으므로, PayFlow는 도메인 페이로드와 별도로 운영 추적에 필요한 메타데이터를 헤더에 분리합니다. [Source](https://kafka.apache.org/intro)

### 6.3 Value Payload 기본 형식

모든 이벤트는 아래 공통 형식을 따릅니다.

```json
{
  "eventId": "evt_20260402_000001",
  "eventType": "payments.approved",
  "eventVersion": "v1",
  "occurredAt": "2026-04-02T10:15:30Z",
  "producer": "payment-service",
  "traceId": "tr_8a4d14e1",
  "data": {
    "...": "domain specific fields"
  }
}
```

이 형식은 “이벤트 자체의 식별 정보”와 “실제 도메인 데이터”를 분리하기 위한 구조입니다.  
이렇게 나누면 나중에 버전이 바뀌거나 운영 메타데이터가 늘어나더라도, 도메인 본문을 비교적 안정적으로 유지할 수 있습니다.

---

## 7. 이벤트 상세 명세

## 7.1 `payments.approved`

`payments.approved`는 결제 승인 처리가 정상적으로 완료되었음을 의미하는 핵심 이벤트입니다.  
PayFlow에서 가장 중요한 이벤트이며, `ledger-service`와 `settlement-service`가 후속 처리를 시작하는 출발점이 됩니다.

### 발행 시점
- `payment-service`가 결제 승인 요청을 검증하고
- `Idempotency-Key` 중복 여부를 확인한 뒤
- PostgreSQL에 승인 상태를 저장한 직후

### Kafka Key
- `paymentId`

### Producer
- `payment-service`

### Consumer
- `ledger-service`
- `settlement-service`

### Payload

```json
{
  "eventId": "evt_pay_approved_001",
  "eventType": "payments.approved",
  "eventVersion": "v1",
  "occurredAt": "2026-04-02T10:15:30Z",
  "producer": "payment-service",
  "traceId": "tr_8a4d14e1",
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

### 비즈니스 의미
이 이벤트는 “결제 API 요청이 성공적으로 처리되었고, 후속 서비스는 이제 이 결제를 기준으로 작업을 시작해도 된다”는 신호입니다.  
Kafka의 producer/consumer 분리 구조 덕분에 `payment-service`는 소비자들의 내부 처리 완료를 기다리지 않고 이벤트를 발행할 수 있습니다. [Source](https://kafka.apache.org/intro)

---

## 7.2 `payments.cancelled`

`payments.cancelled`는 이미 승인된 결제가 취소되었음을 나타내는 이벤트입니다.  
이 이벤트는 원장 반대 기록, 정산 제외 처리, 후속 감사 추적 등에 사용됩니다.

### 발행 시점
- `payment-service`가 취소 가능 상태를 검증하고
- 취소 이력을 저장한 직후

### Kafka Key
- `paymentId`

### Producer
- `payment-service`

### Consumer
- `ledger-service`
- `settlement-service`

### Payload

```json
{
  "eventId": "evt_pay_cancelled_001",
  "eventType": "payments.cancelled",
  "eventVersion": "v1",
  "occurredAt": "2026-04-02T11:00:10Z",
  "producer": "payment-service",
  "traceId": "tr_91ce1002",
  "data": {
    "paymentId": "pay_001",
    "cancelId": "can_001",
    "orderId": "ORD-20260402-0001",
    "cancelAmount": 129000,
    "currency": "KRW",
    "status": "CANCELLED",
    "reason": "USER_REQUEST",
    "cancelledAt": "2026-04-02T11:00:09Z"
  }
}
```

### 비즈니스 의미
이 이벤트는 승인만 처리하는 시스템이 아니라, 실제 결제 도메인에서 중요한 취소 시나리오까지 고려했다는 점을 보여줍니다.  
같은 `paymentId`를 key로 사용하면 승인과 취소 이벤트의 상대적 흐름을 추적하기도 쉬워집니다. [Source](https://kafka.apache.org/intro)

---

## 7.3 `settlements.scheduled`

`settlements.scheduled`는 특정 결제 건 또는 결제 집합이 정산 대상에 포함되었음을 나타내는 이벤트입니다.  
이 이벤트는 현재 MVP에서 반드시 외부로 노출해야 하는 핵심 이벤트라기보다는, 정산 흐름을 명확히 설명하기 위한 확장 포인트에 가깝습니다.

### 발행 시점
- `settlement-service`가 정산 대상을 생성했을 때
- 혹은 정산 배치 실행 전에 준비 상태를 만들었을 때

### Kafka Key
- `settlementId`

### Producer
- `settlement-service`

### Consumer
- 향후 확장 소비자
- 내부 후속 처리 컴포넌트

### Payload

```json
{
  "eventId": "evt_settlement_scheduled_001",
  "eventType": "settlements.scheduled",
  "eventVersion": "v1",
  "occurredAt": "2026-04-02T23:50:00Z",
  "producer": "settlement-service",
  "traceId": "tr_settle_001",
  "data": {
    "settlementId": "set_001",
    "paymentId": "pay_001",
    "status": "READY",
    "scheduledFor": "2026-04-03T00:10:00Z",
    "amount": 129000,
    "currency": "KRW"
  }
}
```

### 비즈니스 의미
이 이벤트는 결제 승인 이후 정산이 별도 상태 전이를 갖는 흐름이라는 점을 보여줍니다.  
즉, 결제 승인과 정산 완료는 하나의 동작이 아니라, 시간차와 상태 전이를 가지는 별도 비즈니스 흐름입니다.

---

## 7.4 `settlements.completed`

`settlements.completed`는 정산이 정상적으로 종료되었음을 나타내는 이벤트입니다.  
이 이벤트는 정산 완료 알림, 회계 반영, 리포팅 연계 등 추가 확장을 위한 기준점이 됩니다.

### 발행 시점
- `settlement-service`가 정산 처리 완료 상태를 저장한 직후

### Kafka Key
- `settlementId`

### Producer
- `settlement-service`

### Consumer
- 향후 리포팅/알림/감사 서비스

### Payload

```json
{
  "eventId": "evt_settlement_completed_001",
  "eventType": "settlements.completed",
  "eventVersion": "v1",
  "occurredAt": "2026-04-03T00:10:15Z",
  "producer": "settlement-service",
  "traceId": "tr_settle_001",
  "data": {
    "settlementId": "set_001",
    "paymentId": "pay_001",
    "status": "COMPLETED",
    "completedAt": "2026-04-03T00:10:14Z",
    "amount": 129000,
    "currency": "KRW"
  }
}
```

---

## 8. 소비자별 처리 책임

이벤트는 하나의 토픽에 기록되지만, 각 소비자는 같은 이벤트를 서로 다른 목적에 따라 해석합니다.  
Kafka는 다수의 consumer가 같은 이벤트 스트림을 독립적으로 읽을 수 있기 때문에, PayFlow는 이벤트를 기준으로 서비스 책임을 분리할 수 있습니다. [Source](https://kafka.apache.org/intro)

| Consumer | 구독 이벤트 | 책임 |
|---|---|---|
| `ledger-service` | `payments.approved`, `payments.cancelled` | 승인/취소에 따른 원장 기록 생성 |
| `settlement-service` | `payments.approved`, `payments.cancelled` | 정산 대상 생성, 제외, 상태 보정 |
| 확장 소비자 | `settlements.completed` 등 | 리포트, 알림, 감사 로그, 운영 지표 |

이 구조의 장점은 `payment-service`가 후속 서비스의 내부 로직을 직접 알 필요가 없다는 점입니다.  
즉, 승인 요청을 처리하는 서비스와 후속 비즈니스 서비스를 느슨하게 연결하여 변경 비용을 낮출 수 있습니다. [Source](https://kafka.apache.org/intro)

---

## 9. 순서 보장과 Partition 전략

Kafka에서는 같은 key를 가진 이벤트가 같은 partition으로 라우팅되고, 그 partition 안에서는 기록 순서가 유지됩니다.  
PayFlow는 이 특성을 활용하여 결제 관련 이벤트는 `paymentId`, 정산 관련 이벤트는 `settlementId`를 key로 사용합니다. [Source](https://kafka.apache.org/intro)

예를 들어 하나의 결제 건에서 다음 순서를 기대할 수 있습니다.

1. `payments.approved`
2. `payments.cancelled` (필요 시)

이때 두 이벤트가 같은 `paymentId`를 key로 사용하면, 같은 partition 안에서 순서를 유지하면서 소비할 수 있습니다. 이 전략은 결제 상태 전이 추적과 재처리 안정성 측면에서 중요합니다. [Source](https://kafka.apache.org/intro)

---

## 10. 중복 처리와 멱등성

PayFlow에서 멱등성은 API 진입 지점과 이벤트 소비 지점 모두에서 중요합니다.

먼저 API 레벨에서는 클라이언트가 `Idempotency-Key`를 보내고, 서버는 같은 요청이 재시도되더라도 같은 결과를 반환하도록 설계합니다. Stripe도 네트워크 오류나 연결 문제 상황에서 같은 요청을 안전하게 재시도할 수 있도록 idempotency key 사용을 권장합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

이벤트 레벨에서는 Kafka 소비자가 같은 이벤트를 다시 읽을 가능성을 고려해야 합니다.  
따라서 `ledger-service`와 `settlement-service`는 이벤트를 처리할 때 `eventId`, `paymentId`, `settlementId`를 기준으로 중복 반영을 막는 전략을 가져야 합니다. 이 문서는 구현 세부 코드까지 다루지는 않지만, 최소한 다음 원칙을 따릅니다.

- 이벤트는 재전송될 수 있다고 가정한다
- 소비자는 중복 처리에 안전해야 한다
- 데이터 저장 시 unique 제약 또는 처리 이력 테이블을 활용할 수 있다
- 승인 요청의 원본 식별값인 `idempotencyKey`를 추적 정보로 남긴다

이렇게 하면 “API 요청의 멱등성”과 “이벤트 소비의 멱등성”을 분리해서 설명할 수 있습니다.

---

## 11. 실패 처리와 재시도 관점

Kafka는 이벤트를 토픽에 저장하고 다시 읽을 수 있기 때문에, 일시적인 소비 실패가 전체 흐름 손실로 바로 이어지지 않도록 설계할 수 있습니다. Kafka는 이벤트 스트림을 내구성 있게 저장하고, 소비자가 이를 읽고 처리하는 구조를 제공합니다. [Source](https://kafka.apache.org/intro)

PayFlow에서 고려하는 기본 방향은 다음과 같습니다.

- producer 발행 실패 시 애플리케이션 로그와 재시도 정책으로 대응
- consumer 처리 실패 시 재시도 가능한 오류와 불가능한 오류를 구분
- 중복 소비를 고려한 idempotent consumer 설계
- 장기 실패 이벤트는 운영 문서(`docs/failure-scenarios.md`)에서 별도 관리

즉, 이벤트 명세 문서에서는 “어떤 실패가 가능한가”를 인식하고, “이벤트는 재처리 가능한 구조로 설계한다”는 원칙을 명확히 남기는 것이 중요합니다.

---

## 12. 버전 관리 전략

이벤트는 한 번 배포되면 여러 소비자가 의존할 수 있으므로, 버전 정책이 필요합니다.  
PayFlow는 각 이벤트에 `eventVersion` 필드를 포함하고, 초기 버전은 모두 `v1`로 정의합니다.

버전 관리 원칙은 다음과 같습니다.

- 하위 호환 가능한 필드 추가는 같은 메이저 버전 안에서 관리
- 기존 의미를 깨는 변경은 새 버전(`v2`) 이벤트로 분리
- 가능하면 기존 필드는 바로 제거하지 않고 deprecated 처리
- consumer는 자신이 지원하는 버전을 명시적으로 처리

이 전략은 포트폴리오 수준에서도 충분히 설명 가능한 현실적인 기준입니다.

---

## 13. 권장 JSON 예시 모음

### 13.1 승인 이벤트 예시

```json
{
  "eventId": "evt_pay_approved_001",
  "eventType": "payments.approved",
  "eventVersion": "v1",
  "occurredAt": "2026-04-02T10:15:30Z",
  "producer": "payment-service",
  "traceId": "tr_8a4d14e1",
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

### 13.2 취소 이벤트 예시

```json
{
  "eventId": "evt_pay_cancelled_001",
  "eventType": "payments.cancelled",
  "eventVersion": "v1",
  "occurredAt": "2026-04-02T11:00:10Z",
  "producer": "payment-service",
  "traceId": "tr_91ce1002",
  "data": {
    "paymentId": "pay_001",
    "cancelId": "can_001",
    "orderId": "ORD-20260402-0001",
    "cancelAmount": 129000,
    "currency": "KRW",
    "status": "CANCELLED",
    "reason": "USER_REQUEST",
    "cancelledAt": "2026-04-02T11:00:09Z"
  }
}
```

### 13.3 정산 스케줄 이벤트 예시

```json
{
  "eventId": "evt_settlement_scheduled_001",
  "eventType": "settlements.scheduled",
  "eventVersion": "v1",
  "occurredAt": "2026-04-02T23:50:00Z",
  "producer": "settlement-service",
  "traceId": "tr_settle_001",
  "data": {
    "settlementId": "set_001",
    "paymentId": "pay_001",
    "status": "READY",
    "scheduledFor": "2026-04-03T00:10:00Z",
    "amount": 129000,
    "currency": "KRW"
  }
}
```

### 13.4 정산 완료 이벤트 예시

```json
{
  "eventId": "evt_settlement_completed_001",
  "eventType": "settlements.completed",
  "eventVersion": "v1",
  "occurredAt": "2026-04-03T00:10:15Z",
  "producer": "settlement-service",
  "traceId": "tr_settle_001",
  "data": {
    "settlementId": "set_001",
    "paymentId": "pay_001",
    "status": "COMPLETED",
    "completedAt": "2026-04-03T00:10:14Z",
    "amount": 129000,
    "currency": "KRW"
  }
}
```

---

## 14. 다른 문서와의 연결

이 문서는 이벤트 자체의 명세를 다루며, 다른 문서와 다음처럼 연결됩니다.

- `README.md`: 프로젝트 전체 개요와 핵심 메시지
- `docs/architecture.md`: 이벤트가 전체 구조에서 어떤 위치를 가지는지 설명
- `docs/api-spec.md`: 어떤 API 호출이 어떤 이벤트를 유발하는지 설명
- `docs/erd.md`: 이벤트 결과가 어떤 테이블 구조와 연결되는지 설명
- `docs/failure-scenarios.md`: 이벤트 발행 실패, 중복 소비, 재처리 전략 설명
- `docs/local-run.md`: Kafka 포함 로컬 실행 및 검증 방법 설명

즉, README가 “왜 Kafka를 쓰는가”를 설명한다면, 이 문서는 “그래서 어떤 이벤트를 어떤 구조로 주고받는가”를 구체화하는 역할을 합니다.

---

## 15. 한 문장 요약

PayFlow의 이벤트 명세는 결제 승인과 취소 같은 핵심 도메인 사건을 Kafka 토픽으로 정의하고, `payment-service`의 동기 처리 이후 원장과 정산 흐름을 비동기로 분리할 수 있도록 공통 페이로드 구조, key 전략, 멱등성 추적 정보, 버전 정책을 함께 정리한 문서입니다. Kafka는 producer/consumer 분리, topic 기반 저장, key 기반 순서 보장, 내구성 있는 이벤트 저장을 제공하므로 이러한 구조를 설명하는 데 적합합니다. [Source](https://kafka.apache.org/intro)
