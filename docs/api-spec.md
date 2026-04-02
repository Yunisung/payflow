# docs/api-spec.md

## 1. 문서 목적

이 문서는 PayFlow의 REST API를 정의하기 위한 명세 문서입니다.  
PayFlow는 결제 승인과 취소처럼 사용자 요청에 직접 응답해야 하는 흐름은 REST API로 명확하게 제공하고, 원장 기록과 정산 준비 같은 후속 처리 흐름은 Kafka 이벤트로 분리합니다. 즉, API는 “사용자 요청을 안전하게 처리하는 진입점”이고, 이벤트는 “후속 비즈니스 흐름을 느슨하게 연결하는 수단”이라는 역할 분리를 갖습니다. Kafka는 producer와 consumer를 분리하고 이벤트를 내구성 있게 저장할 수 있으므로, 이러한 구조를 설명하는 데 적합합니다. [Source](https://kafka.apache.org/intro)

또한 PayFlow는 결제 도메인 특성상 중복 요청 방지가 중요하므로, 승인·취소처럼 상태를 변경하는 `POST` 요청에는 `Idempotency-Key`를 사용합니다. Stripe도 네트워크 오류나 재시도 상황에서 같은 요청이 두 번 처리되지 않도록 idempotency key 사용을 권장하며, 동일 키 재사용 시 최초 결과를 기준으로 같은 응답을 반환하는 방식을 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 2. API 설계 방향

PayFlow의 API는 “많은 기능을 한 번에 넣는 것”보다 “결제·취소·조회·정산 실행이라는 핵심 흐름을 명확하게 보여주는 것”에 초점을 맞춥니다.  
따라서 현재 API는 결제 도메인의 핵심 유스케이스를 설명할 수 있을 만큼 충분히 작고, 동시에 Redis 기반 멱등성, PostgreSQL 기반 정합성, Kafka 기반 후속 이벤트 분리까지 자연스럽게 연결되도록 설계합니다. PostgreSQL은 최종 상태를 보관하는 Source of Truth이고, Redis는 빠른 중복 요청 방지를 위한 보조 계층으로 동작합니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html) [Source](https://docs.stripe.com/api/idempotent_requests)

이 문서의 핵심은 단순히 “어떤 URL이 있다”를 나열하는 것이 아니라, 각 API가 **어떤 비즈니스 의미를 가지는지**, **상태를 어떻게 바꾸는지**, **어떤 이벤트를 유발하는지**, **어떤 오류를 어떻게 반환하는지**를 함께 설명하는 데 있습니다.

---

## 3. 공통 규칙

## 3.1 Base URL

PayFlow의 API는 서비스별로 다음과 같은 기준 URL을 사용합니다.

| Service | Base URL | 역할 |
|---|---|---|
| `payment-service` | `/api/v1/payments` | 결제 승인, 취소, 단건 조회 |
| `settlement-service` | `/api/v1/settlements` | 정산 조회, 정산 실행 |

로컬 실행 기준 예시는 다음과 같습니다.

- `payment-service`: `http://localhost:8080`
- `settlement-service`: `http://localhost:8082`

---

## 3.2 Content Type

모든 요청과 응답은 기본적으로 JSON을 사용합니다.

```http
Content-Type: application/json
Accept: application/json
```

---

## 3.3 공통 헤더

상태를 변경하는 요청에는 `Idempotency-Key`를 사용합니다.  
Stripe 문서도 idempotency key는 생성/수정 요청에 사용하고, `GET`과 `DELETE`에는 효과가 없다고 설명합니다. PayFlow는 이 원칙을 따라 결제 승인과 결제 취소 같은 `POST` 요청에만 `Idempotency-Key`를 요구합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

| Header | Required | 설명 |
|---|---|---|
| `Content-Type: application/json` | Yes | JSON 요청 본문 |
| `Accept: application/json` | Yes | JSON 응답 수신 |
| `Idempotency-Key` | POST only | 승인/취소 등 상태 변경 요청의 중복 방지 키 |
| `X-Trace-Id` | Optional | 요청 추적용 식별자 |

---

## 3.4 공통 응답 형식

PayFlow의 API는 성공과 실패 모두에서 응답 구조를 최대한 일관되게 유지합니다.  
이렇게 하면 클라이언트는 API별로 서로 다른 응답 형태를 해석할 필요 없이, `success`, `data`, `error`, `traceId`를 기준으로 공통 처리할 수 있습니다.

### 성공 응답 형식

```json
{
  "success": true,
  "traceId": "tr_8a4d14e1",
  "data": {
    "...": "endpoint specific response"
  }
}
```

### 실패 응답 형식

```json
{
  "success": false,
  "traceId": "tr_8a4d14e1",
  "error": {
    "code": "INVALID_REQUEST",
    "message": "amount must be greater than zero",
    "details": []
  }
}
```

---

## 3.5 공통 상태 코드

| Status | 의미 | 설명 |
|---|---|---|
| `200 OK` | 요청 성공 | 조회, 취소, 실행 결과 반환 |
| `201 Created` | 생성 성공 | 필요 시 신규 리소스 생성 의미를 강조할 때 사용 |
| `400 Bad Request` | 잘못된 요청 | 필수값 누락, 형식 오류 |
| `404 Not Found` | 리소스 없음 | 결제 또는 정산 대상을 찾지 못함 |
| `409 Conflict` | 상태 충돌 | 이미 취소된 결제, 같은 멱등키의 다른 파라미터 사용 |
| `422 Unprocessable Entity` | 비즈니스 검증 실패 | 취소 불가 상태, 정산 불가 상태 |
| `500 Internal Server Error` | 서버 오류 | 예기치 않은 내부 오류 |

---

## 4. 결제 API

## 4.1 결제 승인

### Endpoint

```http
POST /api/v1/payments/approve
```

### 설명

결제 승인 API는 PayFlow의 핵심 진입점입니다.  
이 요청은 `payment-service`에서 처리되며, 먼저 `Idempotency-Key`를 확인해 중복 요청을 방지하고, 이후 PostgreSQL에 승인 상태를 저장합니다. 승인 완료 후에는 `payments.approved` 이벤트를 발행해 원장 기록과 정산 준비 흐름으로 연결합니다. 이 구조는 “동기 요청은 안전하게 처리하고, 후속 작업은 비동기로 분리한다”는 PayFlow 전체 구조와 일치합니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)

### Request Headers

```http
Content-Type: application/json
Accept: application/json
Idempotency-Key: pay-approve-001
X-Trace-Id: tr_8a4d14e1
```

### Request Body

| Field | Type | Required | 설명 |
|---|---|---|---|
| `orderId` | String | Yes | 주문 식별자 |
| `userId` | String | Yes | 사용자 식별자 |
| `amount` | Number | Yes | 결제 금액 |
| `currency` | String | Yes | 통화 코드, 예: `KRW` |
| `method` | String | Yes | 결제 수단, 예: `CARD` |
| `merchantId` | String | No | 가맹점 식별자 |
| `description` | String | No | 결제 설명 |

### Request Example

```json
{
  "orderId": "ORD-20260402-0001",
  "userId": "USER-1001",
  "amount": 129000,
  "currency": "KRW",
  "method": "CARD",
  "merchantId": "MRC-001",
  "description": "PayFlow portfolio payment"
}
```

### Response Example

```json
{
  "success": true,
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

### 처리 결과

이 API가 성공하면 다음이 보장됩니다.

- Redis에 `Idempotency-Key`가 기록됨
- PostgreSQL에 승인 상태가 저장됨
- `payments.approved` 이벤트가 발행됨
- `ledger-service`, `settlement-service`가 후속 작업을 시작할 수 있음

Kafka는 이벤트를 publish/subscribe하고, producer와 consumer를 분리할 수 있으므로 이런 후속 처리 구조에 적합합니다. [Source](https://kafka.apache.org/intro)

### 주요 오류 예시

#### 400 Bad Request

```json
{
  "success": false,
  "traceId": "tr_8a4d14e1",
  "error": {
    "code": "INVALID_REQUEST",
    "message": "amount must be greater than zero",
    "details": []
  }
}
```

#### 409 Conflict

같은 `Idempotency-Key`를 사용했지만 요청 파라미터가 달라진 경우의 예시입니다.  
Stripe도 같은 idempotency key에 대해 원래 요청과 다른 파라미터가 들어오면 오류로 처리한다고 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

```json
{
  "success": false,
  "traceId": "tr_8a4d14e1",
  "error": {
    "code": "IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD",
    "message": "The same Idempotency-Key was used with different request parameters.",
    "details": []
  }
}
```

---

## 4.2 결제 취소

### Endpoint

```http
POST /api/v1/payments/{paymentId}/cancel
```

### 설명

결제 취소 API는 이미 승인된 결제를 취소하는 요청입니다.  
이 요청 역시 상태를 바꾸는 `POST` 요청이므로 `Idempotency-Key`를 사용하며, 취소 가능 상태인지 확인한 뒤 취소 이력을 저장합니다. 처리 완료 후에는 `payments.cancelled` 이벤트를 발행해 원장 반대 기록과 정산 보정 흐름으로 이어질 수 있습니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)

### Path Parameter

| Name | Type | Required | 설명 |
|---|---|---|---|
| `paymentId` | String | Yes | 취소할 결제 식별자 |

### Request Headers

```http
Content-Type: application/json
Accept: application/json
Idempotency-Key: pay-cancel-001
X-Trace-Id: tr_91ce1002
```

### Request Body

| Field | Type | Required | 설명 |
|---|---|---|---|
| `reason` | String | Yes | 취소 사유 |
| `cancelAmount` | Number | No | 부분 취소 확장용 필드 |
| `requestedBy` | String | No | 취소 요청 주체 |

### Request Example

```json
{
  "reason": "USER_REQUEST",
  "cancelAmount": 129000,
  "requestedBy": "USER"
}
```

### Response Example

```json
{
  "success": true,
  "traceId": "tr_91ce1002",
  "data": {
    "paymentId": "pay_001",
    "cancelId": "can_001",
    "status": "CANCELLED",
    "cancelAmount": 129000,
    "currency": "KRW",
    "reason": "USER_REQUEST",
    "cancelledAt": "2026-04-02T11:00:09Z"
  }
}
```

### 주요 오류 예시

#### 404 Not Found

```json
{
  "success": false,
  "traceId": "tr_91ce1002",
  "error": {
    "code": "PAYMENT_NOT_FOUND",
    "message": "Payment not found: pay_001",
    "details": []
  }
}
```

#### 422 Unprocessable Entity

```json
{
  "success": false,
  "traceId": "tr_91ce1002",
  "error": {
    "code": "PAYMENT_NOT_CANCELLABLE",
    "message": "Only APPROVED payments can be cancelled.",
    "details": []
  }
}
```

---

## 4.3 결제 단건 조회

### Endpoint

```http
GET /api/v1/payments/{paymentId}
```

### 설명

결제 단건 조회 API는 특정 결제의 현재 상태를 확인하기 위한 API입니다.  
이 API는 상태를 변경하지 않으므로 `Idempotency-Key`를 사용하지 않습니다. Stripe도 `GET` 요청에는 idempotency key가 효과가 없다고 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

### Path Parameter

| Name | Type | Required | 설명 |
|---|---|---|---|
| `paymentId` | String | Yes | 조회할 결제 식별자 |

### Response Example

```json
{
  "success": true,
  "traceId": "tr_lookup_001",
  "data": {
    "paymentId": "pay_001",
    "orderId": "ORD-20260402-0001",
    "userId": "USER-1001",
    "amount": 129000,
    "currency": "KRW",
    "method": "CARD",
    "status": "APPROVED",
    "approvedAt": "2026-04-02T10:15:29Z",
    "cancelledAt": null
  }
}
```

---

## 5. 정산 API

## 5.1 정산 대상 조회

### Endpoint

```http
GET /api/v1/settlements
```

### 설명

정산 조회 API는 현재 정산 대상 또는 정산 상태를 확인하기 위한 API입니다.  
이 API는 `settlement-service`의 상태를 외부에서 확인할 수 있게 하며, 정산 흐름이 단순 배치 내부 로직이 아니라 조회 가능한 비즈니스 상태라는 점을 보여줍니다.

### Query Parameters

| Name | Type | Required | 설명 |
|---|---|---|---|
| `status` | String | No | `READY`, `PROCESSING`, `COMPLETED`, `FAILED` |
| `paymentId` | String | No | 특정 결제 기준 조회 |
| `from` | String | No | 시작 일시 |
| `to` | String | No | 종료 일시 |

### Response Example

```json
{
  "success": true,
  "traceId": "tr_settlement_list_001",
  "data": {
    "items": [
      {
        "settlementId": "set_001",
        "paymentId": "pay_001",
        "amount": 129000,
        "currency": "KRW",
        "status": "READY",
        "scheduledFor": "2026-04-03T00:10:00Z"
      }
    ],
    "count": 1
  }
}
```

---

## 5.2 정산 실행

### Endpoint

```http
POST /api/v1/settlements/run
```

### 설명

정산 실행 API는 `READY` 상태의 정산 대상을 실행하기 위한 운영성 API입니다.  
이 API는 실제 서비스에서는 스케줄러나 배치가 대체할 수 있지만, 포트폴리오에서는 정산 상태 전이와 후속 흐름을 직접 검증할 수 있도록 명시적인 실행 엔드포인트를 제공합니다. 처리 결과는 PostgreSQL에 반영되며, 필요에 따라 `settlements.completed` 같은 이벤트로 확장할 수 있습니다. Kafka는 이벤트 스트림을 저장하고 다양한 소비자에게 전달할 수 있으므로, 이런 후속 확장 구조를 설명하기에 적합합니다. [Source](https://kafka.apache.org/intro)

### Request Body

| Field | Type | Required | 설명 |
|---|---|---|---|
| `requestedBy` | String | No | 실행 주체 |
| `limit` | Number | No | 한 번에 처리할 최대 건수 |
| `dryRun` | Boolean | No | 실제 반영 없이 대상만 확인 |

### Request Example

```json
{
  "requestedBy": "SYSTEM",
  "limit": 100,
  "dryRun": false
}
```

### Response Example

```json
{
  "success": true,
  "traceId": "tr_settlement_run_001",
  "data": {
    "requestedBy": "SYSTEM",
    "processedCount": 1,
    "completedCount": 1,
    "failedCount": 0,
    "startedAt": "2026-04-03T00:10:00Z",
    "finishedAt": "2026-04-03T00:10:14Z"
  }
}
```

### 주요 오류 예시

```json
{
  "success": false,
  "traceId": "tr_settlement_run_001",
  "error": {
    "code": "SETTLEMENT_EXECUTION_FAILED",
    "message": "One or more settlement items failed during execution.",
    "details": []
  }
}
```

---

## 6. 상태 모델

PayFlow의 API는 단순 CRUD보다 상태 전이 기반 흐름을 보여주는 데 의미가 있습니다.  
따라서 응답에서도 각 리소스의 현재 상태를 명확하게 드러내는 것이 중요합니다.

## 6.1 Payment Status

| Status | 설명 |
|---|---|
| `PENDING` | 승인 전 대기 상태 |
| `APPROVED` | 승인 완료 |
| `CANCELLED` | 취소 완료 |
| `FAILED` | 승인 또는 처리 실패 |

## 6.2 Settlement Status

| Status | 설명 |
|---|---|
| `READY` | 정산 대상 생성 완료 |
| `PROCESSING` | 정산 처리 중 |
| `COMPLETED` | 정산 완료 |
| `FAILED` | 정산 실패 |

---

## 7. 멱등성 규칙

PayFlow에서 멱등성은 “클라이언트가 재시도하더라도 같은 비즈니스 요청이 두 번 처리되지 않게 하는 것”을 의미합니다.  
Stripe는 같은 idempotency key에 대해 최초 요청의 상태 코드와 응답 본문을 저장해두고, 동일 요청 재시도 시 같은 결과를 돌려주는 방식을 설명합니다. 또한 동일 키에 다른 파라미터가 들어오면 오류로 처리합니다. PayFlow도 이 원칙을 따라 승인·취소 요청에 `Idempotency-Key`를 사용합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

### 규칙 요약

- `POST /payments/approve` 는 `Idempotency-Key`가 필수입니다
- `POST /payments/{paymentId}/cancel` 도 `Idempotency-Key`가 필수입니다
- 동일한 키 + 동일한 요청 본문이면 같은 결과를 반환합니다
- 동일한 키 + 다른 요청 본문이면 `409 Conflict`를 반환합니다
- `GET` 요청에는 `Idempotency-Key`를 사용하지 않습니다
- 키는 Redis에 빠르게 조회 가능한 형태로 보관하고, 최종 상태는 PostgreSQL에 기록합니다

이 구조는 README와 architecture 문서에서 설명한 “Redis는 빠른 보호 장치, PostgreSQL은 최종 정합성 저장소”라는 역할 분리와 일치합니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html) [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 8. API와 이벤트의 연결

PayFlow의 REST API는 단독으로 끝나지 않고, 후속 이벤트 흐름과 연결됩니다.  
즉, API는 사용자 요청을 안전하게 처리하는 동기 진입점이고, 이벤트는 그 이후 비즈니스 작업을 서비스별로 나누는 비동기 연결점입니다. Kafka는 publish/subscribe, durable storage, producer/consumer decoupling을 제공하므로 이 구조를 설명하는 데 적합합니다. [Source](https://kafka.apache.org/intro)

| API | 동기 처리 결과 | 후속 이벤트 |
|---|---|---|
| `POST /api/v1/payments/approve` | 결제 승인 저장 | `payments.approved` |
| `POST /api/v1/payments/{paymentId}/cancel` | 취소 이력 저장 | `payments.cancelled` |
| `POST /api/v1/settlements/run` | 정산 상태 전이 | `settlements.completed` 또는 내부 후속 이벤트 |

이 표는 API 문서와 `docs/event-spec.md`를 연결하는 핵심 기준입니다.

---

## 9. 예시 시나리오

## 9.1 승인 요청 성공

1. 클라이언트가 `POST /api/v1/payments/approve` 호출  
2. `payment-service`가 `Idempotency-Key` 확인  
3. PostgreSQL에 승인 상태 저장  
4. 성공 응답 반환  
5. `payments.approved` 이벤트 발행  
6. `ledger-service`, `settlement-service`가 후속 처리 시작

## 9.2 승인 요청 재시도

1. 클라이언트가 네트워크 문제로 같은 요청을 다시 전송  
2. 같은 `Idempotency-Key`가 확인됨  
3. 서버는 이미 처리된 결과를 재사용  
4. 중복 결제 없이 동일 응답 반환

이 시나리오는 결제 시스템에서 가장 중요한 안정성 포인트 중 하나이며, Stripe의 멱등성 가이드와도 같은 방향입니다. [Source](https://docs.stripe.com/api/idempotent_requests)

## 9.3 승인 후 정산 실행

1. 승인 이벤트로 정산 대상이 생성됨  
2. 운영 또는 배치가 `POST /api/v1/settlements/run` 호출  
3. `READY` 상태 대상이 처리됨  
4. 처리 결과가 `COMPLETED` 또는 `FAILED`로 전이됨

---

## 10. 다른 문서와의 연결

이 문서는 API 명세만 단독으로 설명하지 않고, 다른 문서와 함께 읽을 때 완성됩니다.

- `README.md`: 프로젝트 전체 소개와 Quick Start
- `docs/architecture.md`: API가 전체 구조 안에서 어떤 위치를 가지는지 설명
- `docs/event-spec.md`: 각 API가 어떤 Kafka 이벤트로 이어지는지 설명
- `docs/erd.md`: API가 어떤 데이터 모델을 변경하는지 설명
- `docs/failure-scenarios.md`: 중복 요청, 취소 충돌, 정산 실패 대응 설명
- `docs/local-run.md`: 실제 호출 방법과 검증 절차 설명

즉, README가 프로젝트의 큰 그림을 보여준다면, 이 문서는 그 그림 안에서 “클라이언트가 어떤 요청을 보내고 어떤 응답을 받는가”를 구체화하는 역할을 합니다.

---

## 11. 한 문장 요약

PayFlow의 API 명세는 결제 승인과 취소 같은 핵심 요청을 REST API로 안전하게 처리하고, `Idempotency-Key`를 통해 중복 요청을 방지하며, 승인 이후의 원장·정산 흐름은 Kafka 이벤트로 분리하는 구조를 요청/응답 형식, 상태 코드, 오류 모델, 상태 전이 기준까지 포함해 정리한 문서입니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)
