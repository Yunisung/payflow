# docs/failure-scenarios.md

## 1. 문서 목적

이 문서는 PayFlow에서 발생할 수 있는 주요 장애 시나리오와 그에 대한 복구 전략을 정리하기 위한 문서입니다.  
PayFlow는 결제 승인, 결제 취소, 원장 기록, 정산 처리라는 핵심 도메인을 다루기 때문에, 정상 흐름만 설명하는 것보다 **어떤 지점에서 실패가 발생할 수 있는지**, **그 실패를 어떤 방식으로 완화할지**, **어떻게 재처리와 복구를 설계할지**를 함께 설명하는 것이 더 중요합니다. PostgreSQL은 데이터 무결성을 제약 조건으로 보장하고, Kafka는 이벤트를 내구성 있게 저장하며 재처리를 가능하게 하고, Kubernetes는 비정상 컨테이너를 재시작하고 롤아웃/롤백을 지원하므로, PayFlow는 각 계층의 역할을 분리해 장애를 다룹니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html) [Source](https://kafka.apache.org/intro) [Source](https://kubernetes.io/docs/concepts/overview/)

이 문서의 목적은 “장애를 완전히 없앴다”를 주장하는 것이 아니라, **어떤 실패를 예상하고 있는지**, **사용자 요청을 어디까지 안전하게 보호하는지**, **운영자가 어떤 순서로 복구해야 하는지**를 명확하게 보여주는 데 있습니다.

---

## 2. 장애 대응 기본 원칙

PayFlow는 장애 대응에서도 README와 architecture 문서의 구조를 그대로 따릅니다.  
즉, 결제 승인과 취소는 REST API를 통해 안전하게 처리하고, 중복 요청은 `Idempotency-Key`로 제어하며, 최종 상태는 PostgreSQL이 책임지고, 후속 처리 실패는 Kafka 기반 재처리 가능한 구조로 분리합니다. Stripe는 동일한 idempotency key로 요청이 재시도되면 최초 결과를 기준으로 같은 응답을 반환해야 하며, 같은 키에 다른 파라미터가 들어오면 오류로 처리해야 한다고 설명합니다. Kafka는 이벤트를 publish/subscribe하고 내구성 있게 저장하며, 소비자는 다시 읽고 재처리할 수 있습니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)

PayFlow의 기본 원칙은 다음과 같습니다.

- 사용자 요청의 중복 실행보다 **안전한 실패(fail-safe)** 를 우선한다
- 최종 정합성은 PostgreSQL이 책임진다
- 후속 처리 실패는 동기 API 실패와 분리해서 다룬다
- Kafka 소비자는 재처리 가능성을 전제로 설계한다
- 운영 계층에서는 Kubernetes의 self-healing, rollout, readiness/liveness probe를 활용해 장애 전파를 줄인다 [Source](https://kubernetes.io/docs/concepts/overview/)

---

## 3. 장애 분류

PayFlow는 장애를 다음 다섯 계층으로 나누어 봅니다.

| 분류 | 설명 | 대표 예시 |
|---|---|---|
| 요청 계층 장애 | 클라이언트 요청 자체의 문제 | 잘못된 파라미터, 멱등키 충돌 |
| 애플리케이션 계층 장애 | 서비스 로직 실행 중 발생 | 취소 불가 상태, 처리 중 예외 |
| 데이터 계층 장애 | PostgreSQL, Redis 관련 문제 | DB 저장 실패, unique constraint 충돌 |
| 이벤트 계층 장애 | Kafka 발행/소비 문제 | 이벤트 발행 실패, 소비 지연, 중복 소비 |
| 운영 계층 장애 | 컨테이너/배포/오케스트레이션 문제 | Pod 비정상, 롤아웃 실패, 설정 누락 |

이렇게 나누면 장애를 단순히 “에러가 났다”로 보지 않고, **어느 레이어에서 실패했는지에 따라 복구 전략이 달라진다**는 점을 설명할 수 있습니다.

---

## 4. 전체 장애 대응 흐름

PayFlow는 사용자 요청이 실패하더라도 무조건 재실행하는 방식보다, “이 요청이 이미 처리되었는가”, “최종 상태가 어디에 기록되었는가”, “후속 이벤트가 누락되었는가”를 순서대로 확인하는 방식으로 복구합니다. Stripe의 idempotency 원칙은 네트워크 오류 상황에서도 같은 요청이 두 번 처리되지 않도록 하는 데 초점이 있고, Kafka는 후속 처리를 다시 읽어 재적용할 수 있게 해줍니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)

```mermaid
flowchart TD
    A[Client Request] --> B{Idempotency-Key valid?}
    B -- No --> C[400 / 409 응답]
    B -- Yes --> D{Business validation OK?}
    D -- No --> E[4xx 응답]
    D -- Yes --> F{PostgreSQL 저장 성공?}
    F -- No --> G[5xx 응답 / 저장 실패 복구]
    F -- Yes --> H{Kafka 발행 성공?}
    H -- No --> I[이벤트 누락 탐지 / 재발행 대상]
    H -- Yes --> J[정상 응답]
    I --> K[Consumer replay or operational recovery]
```

이 구조의 핵심은 **동기 요청의 성공 기준**과 **비동기 후속 처리의 성공 기준**을 분리하는 것입니다.  
결제가 승인되어 DB에 반영되었는지, 후속 이벤트가 정상 발행되었는지, 소비자가 그것을 처리했는지는 서로 다른 복구 경로를 가집니다.

---

## 5. 요청 계층 장애 시나리오

## 5.1 잘못된 결제 승인 요청

### 상황
클라이언트가 필수 필드 없이 결제 승인 API를 호출하거나, `amount <= 0` 같은 잘못된 파라미터를 전달한 경우입니다.

### 영향
비즈니스 처리가 시작되지 않으며, 결제 상태도 저장되지 않습니다.

### 대응
- `400 Bad Request` 반환
- 멱등 결과는 저장하지 않음
- 클라이언트가 요청을 수정한 뒤 다시 호출해야 함

Stripe도 요청 검증 실패나 아직 실제 엔드포인트 실행이 시작되지 않은 경우에는 idempotent result를 저장하지 않으며, 이런 요청은 재시도할 수 있다고 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

### 복구 전략
- 서버는 실패 응답만 반환
- 클라이언트는 요청 값을 수정 후 재전송
- 운영 개입은 필요하지 않음

---

## 5.2 동일 `Idempotency-Key` 재사용 + 동일 요청

### 상황
클라이언트가 네트워크 오류나 응답 타임아웃 때문에 같은 승인 요청을 다시 보내는 경우입니다.

### 영향
같은 결제가 두 번 생성되면 안 되므로, 중복 실행 방지가 핵심입니다.

### 대응
- Redis 또는 영속 저장소에서 기존 멱등키를 확인
- 이미 처리된 요청이면 최초 결과를 그대로 반환
- PostgreSQL에는 중복 결제 레코드가 생성되지 않아야 함

Stripe는 같은 idempotency key에 대해 최초 요청의 상태 코드와 응답 본문을 저장하고, 이후 같은 요청이 들어오면 같은 결과를 반환한다고 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

### 복구 전략
- 클라이언트는 같은 키로 안전하게 재시도 가능
- 서버는 “중복 실행”이 아니라 “기존 결과 재사용”으로 처리
- 운영자는 중복 결제가 아니라 정상 재시도 시나리오로 해석

---

## 5.3 동일 `Idempotency-Key` 재사용 + 다른 요청 본문

### 상황
같은 멱등키를 사용했지만 `amount`, `orderId` 등 요청 파라미터가 달라진 경우입니다.

### 영향
이 상황을 허용하면 요청 식별이 깨지고, 동일 키의 의미가 모호해집니다.

### 대응
- `409 Conflict` 반환
- 새 요청으로 처리하지 않음
- 클라이언트는 새로운 `Idempotency-Key`로 다시 요청해야 함

Stripe는 같은 키에 다른 파라미터가 들어오면 오류를 반환하여 잘못된 재사용을 막는다고 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

### 복구 전략
- 서버는 요청을 거절
- 클라이언트는 새 키로 올바른 요청 생성
- 운영자는 API 오용 또는 클라이언트 구현 문제로 분석

---

## 5.4 이미 취소된 결제 재취소

### 상황
이미 `CANCELLED` 상태인 결제를 다시 취소하려는 경우입니다.

### 영향
도메인 상태 전이가 깨질 수 있으며, 원장/정산 보정이 중복 반영될 위험이 있습니다.

### 대응
- `422 Unprocessable Entity` 또는 `409 Conflict` 반환
- 취소 이력과 상태를 조회해 더 이상의 상태 변경을 막음
- 원장 및 정산 후속 이벤트는 새로 발행하지 않음

### 복구 전략
- 클라이언트는 현재 상태를 다시 조회
- 운영자는 중복 취소 요청 원인을 확인
- 필요 시 API 응답 메시지를 구체화해 재시도 방지

---

## 6. 애플리케이션 계층 장애 시나리오

## 6.1 승인 처리 중 애플리케이션 예외 발생

### 상황
`payment-service`가 요청을 받았지만 내부 예외로 인해 승인 로직을 끝까지 수행하지 못한 경우입니다.

### 영향
사용자는 `5xx`를 받게 되며, 실제로 결제가 저장되었는지 모호할 수 있습니다.

### 대응
- `traceId` 기준으로 요청 로그 조회
- PostgreSQL에 `payment_id` 또는 `order_id` 기준 데이터가 생성되었는지 확인
- 멱등키 상태와 DB 상태를 함께 확인

### 복구 전략
- DB에 성공 기록이 없으면 같은 `Idempotency-Key`로 재시도 가능
- DB에 성공 기록이 있고 응답만 실패했다면 기존 결과를 재사용
- 응답 실패와 상태 저장 실패를 반드시 분리해서 확인

이 전략은 멱등성의 핵심 목적과 일치합니다. 즉, 네트워크나 서버 오류가 있어도 같은 요청이 중복 반영되지 않아야 합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 6.2 승인 성공 후 응답 전송 실패

### 상황
PostgreSQL 저장까지는 성공했지만, 응답을 클라이언트에 보내기 전에 연결이 끊긴 경우입니다.

### 영향
사용자는 실패로 인식할 수 있지만, 실제 결제는 이미 승인되었을 수 있습니다.

### 대응
- 클라이언트는 같은 `Idempotency-Key`로 재시도
- 서버는 기존 승인 결과를 재사용해서 응답
- 중복 저장을 막기 위해 DB unique constraint와 멱등키 상태를 함께 사용

### 복구 전략
- 사용자 관점에서는 “실패처럼 보였지만 실제로는 성공”한 상황이므로, 재시도 시 같은 결과를 반환하는 것이 가장 중요함
- 운영자는 이 시나리오를 “중복 결제 위험”이 아닌 “응답 손실” 시나리오로 분류

---

## 7. 데이터 계층 장애 시나리오

## 7.1 PostgreSQL 연결 실패

### 상황
애플리케이션이 PostgreSQL에 연결하지 못하거나, 저장 시점에 DB 장애가 발생한 경우입니다.

### 영향
PayFlow의 최종 상태 저장이 불가능하므로, 승인/취소 요청을 안전하게 완료할 수 없습니다.

### 대응
- 상태 변경 API는 실패 처리
- `5xx` 반환
- 승인 성공으로 간주하지 않음
- 소비 서비스도 DB 저장 실패 시 성공 처리로 넘기지 않음

PostgreSQL의 primary key, unique constraint, foreign key는 데이터 무결성의 핵심 장치이며, 최종 상태는 DB에 저장되어야만 확정할 수 있습니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

### 복구 전략
- DB 복구 후 같은 `Idempotency-Key`로 재시도
- DB에 아무 기록도 없다면 신규 처리
- DB에 일부 기록만 있다면 운영자가 상태를 확인한 후 보정

---

## 7.2 Unique Constraint 충돌

### 상황
중복 `order_id`, 중복 `payment_id`, 또는 `(operation_type, idempotency_key)` 충돌이 발생한 경우입니다.

### 영향
데이터 무결성 관점에서는 오히려 중요한 보호 장치입니다.  
이 충돌은 애플리케이션 로직 또는 재시도 처리에서 중복 방지 장치가 실제로 작동했다는 의미일 수 있습니다.

### 대응
- 예외를 잡아 의미 있는 `409 Conflict` 또는 기존 결과 조회 로직으로 변환
- 충돌을 단순 시스템 에러로 숨기지 않음
- 운영 로그에는 중복 원인을 남김

PostgreSQL의 unique constraint는 특정 컬럼 조합의 중복을 방지하는 핵심 수단입니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

### 복구 전략
- 같은 요청의 재시도라면 기존 리소스를 조회해 결과 반환
- 실제 중복 버그라면 애플리케이션 로직 수정
- 운영 측면에서는 무결성 보호에 성공한 사례로 해석 가능

---

## 7.3 Foreign Key 불일치

### 상황
`ledger_entries` 또는 `settlements`가 존재하지 않는 `payments.id`를 참조하려는 경우입니다.

### 영향
후속 처리 데이터가 고아 레코드가 될 위험이 있습니다.

### 대응
- FK 제약으로 저장 자체를 거절
- 소비자 로직은 원본 결제 존재 여부를 재검증
- 이벤트 재처리 또는 순서 보정 필요 여부를 확인

PostgreSQL의 foreign key는 참조 무결성을 보장하며, 관련 데이터 간 일관성을 유지하게 해줍니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

### 복구 전략
- 선행 데이터 저장 여부 확인
- 이벤트 순서나 데이터 동기화 문제 분석
- 필요한 경우 소비자 재처리

---

## 7.4 Redis 장애 또는 응답 지연

### 상황
`Idempotency-Key`를 저장/조회하는 Redis가 내려가거나 응답이 지연되는 경우입니다.

### 영향
중복 요청을 빠르게 차단하는 보호 장치가 약해집니다.  
이 상황에서 무리하게 승인 처리를 계속하면 중복 실행 위험이 커질 수 있습니다.

### 대응
- PayFlow의 기본 정책은 **상태 변경 API를 보수적으로 실패 처리**하는 것입니다
- 즉, Redis 확인이 불가능하면 승인/취소 요청을 일단 `5xx` 또는 서비스 불가 상태로 응답하고, 사용자는 같은 `Idempotency-Key`로 재시도하도록 유도합니다
- PostgreSQL만으로 즉시 대체 처리하는 전략은 가능하지만, 포트폴리오 기본 설계에서는 “안전한 실패”를 우선합니다

### 복구 전략
- Redis 복구 후 같은 멱등키로 재시도
- 운영자는 Redis 상태, 타임아웃 설정, 애플리케이션 fallback 정책 확인
- 장기적으로는 DB 기반 fallback 또는 circuit breaker 전략을 확장 포인트로 둘 수 있음

---

## 8. 이벤트 계층 장애 시나리오

## 8.1 Kafka 발행 실패

### 상황
결제 승인 DB 저장은 성공했지만 `payments.approved` 이벤트 발행이 실패한 경우입니다.

### 영향
클라이언트는 승인 응답을 받았더라도, `ledger-service`와 `settlement-service`가 후속 작업을 시작하지 못할 수 있습니다.

### 대응
- 이 상황은 “결제 실패”가 아니라 “후속 처리 누락 가능성”으로 분류
- 이벤트 발행 실패 로그를 반드시 남김
- 운영자는 승인 데이터와 이벤트 발행 상태를 비교해 누락 이벤트를 탐지

Kafka는 이벤트를 내구성 있게 저장하고, 발행된 이벤트를 여러 소비자가 독립적으로 읽을 수 있게 해주므로, 발행 성공 여부 자체를 별도 관리하는 것이 중요합니다. [Source](https://kafka.apache.org/intro)

### 복구 전략
- 운영자가 누락 이벤트를 재발행
- 또는 outbox 패턴 등으로 확장 가능
- 핵심은 “이미 승인된 결제를 다시 승인하지 않고”, 후속 흐름만 복구하는 것

---

## 8.2 Kafka 소비 지연 또는 Consumer 다운

### 상황
Kafka에는 이벤트가 쌓이지만 `ledger-service` 또는 `settlement-service`가 내려가서 소비하지 못하는 경우입니다.

### 영향
결제 승인 자체는 성공하지만, 원장 기록 또는 정산 준비가 지연됩니다.

### 대응
- API는 정상 응답 가능
- 운영자는 consumer lag를 기준으로 지연을 탐지
- 소비 서비스 복구 후 backlog를 다시 읽도록 함

Kafka의 중요한 장점은 이벤트가 소비 후 바로 사라지지 않고, retention 정책에 따라 보관되며 다시 읽을 수 있다는 점입니다. 또한 producer와 consumer가 decoupled 되어 있어서 producer는 consumer 상태를 기다릴 필요가 없습니다. [Source](https://kafka.apache.org/intro)

### 복구 전략
- 소비 서비스 재기동
- backlog 재처리
- 필요 시 특정 `paymentId` 기준으로 이벤트 흐름 검증

---

## 8.3 이벤트 중복 소비

### 상황
consumer 재시작, 재할당, 재처리 과정에서 같은 이벤트를 두 번 읽는 경우입니다.

### 영향
원장 기록이나 정산 데이터가 중복 생성될 위험이 있습니다.

### 대응
- consumer는 idempotent 하게 설계
- `eventId`, `paymentId`, `settlementId` 기준 중복 반영 방지
- DB unique constraint 또는 처리 이력 테이블 활용

Kafka는 같은 이벤트를 다시 읽을 수 있는 구조이므로, 소비자는 재처리 안전성을 전제로 설계해야 합니다. 같은 key를 가진 이벤트는 같은 partition 안에서 순서가 보장됩니다. [Source](https://kafka.apache.org/intro)

### 복구 전략
- 중복 데이터가 저장되지 않도록 DB 제약으로 보호
- 이미 중복 저장되었다면 운영 보정 스크립트 또는 수동 정리
- 장기적으로는 consumer 처리 이력 구조 강화

---

## 8.4 이벤트 순서 문제

### 상황
같은 결제 건에 대해 승인 이벤트와 취소 이벤트가 예상과 다른 순서로 처리되는 경우입니다.

### 영향
원장이나 정산 상태가 비정상 전이될 수 있습니다.

### 대응
- 이벤트 key를 `paymentId`로 고정
- 같은 key는 같은 partition으로 보내 순서 보장을 활용
- consumer는 현재 DB 상태를 보고 방어적으로 처리

Kafka는 같은 event key를 가진 이벤트가 같은 partition에 기록되고, 그 partition 안에서는 기록 순서가 유지된다고 설명합니다. [Source](https://kafka.apache.org/intro)

### 복구 전략
- 잘못된 순서 반영이 의심되면 해당 `paymentId` 기준으로 DB 상태와 이벤트 로그를 대조
- 필요 시 취소/정산 레코드 보정
- partition key 전략이 올바른지 재검토

---

## 9. 운영 계층 장애 시나리오

## 9.1 잘못된 컨테이너 이미지 또는 설정 배포

### 상황
Kubernetes에 잘못된 이미지, 잘못된 환경변수, 잘못된 Secret/ConfigMap이 배포된 경우입니다.

### 영향
새 Pod가 시작되지 않거나 readiness probe 통과에 실패해 서비스가 비정상 상태가 될 수 있습니다.

### 대응
- readiness probe 실패 여부 확인
- 새 버전 Pod가 Ready 되지 않으면 기존 Pod가 계속 트래픽을 받도록 구성
- 필요 시 rollout rollback 수행

Kubernetes는 automated rollouts and rollbacks, self-healing, secret and configuration management를 제공하며, 준비되지 않은 컨테이너를 클라이언트에 노출하지 않도록 동작할 수 있습니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 복구 전략
- 이전 안정 버전으로 롤백
- 설정값 수정 후 재배포
- readiness/liveness probe 점검

---

## 9.2 애플리케이션 Pod 비정상 종료

### 상황
메모리 부족, 런타임 예외, 설정 문제 등으로 컨테이너가 종료되는 경우입니다.

### 영향
서비스 응답 실패 또는 소비 지연이 발생할 수 있습니다.

### 대응
- Kubernetes가 비정상 컨테이너를 재시작
- readiness/liveness probe로 비정상 인스턴스를 트래픽에서 제외
- 로그와 restart count를 기준으로 원인 분석

Kubernetes는 실패한 컨테이너를 다시 시작하고, 응답하지 않는 컨테이너를 종료하며, Ready 되기 전까지는 클라이언트에 광고하지 않는 self-healing 기능을 제공합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 복구 전략
- 재기동 후 정상 여부 확인
- 반복 재시작이면 이미지/설정/리소스 제한 점검
- consumer라면 backlog 재처리 여부까지 확인

---

## 9.3 서비스 디스커버리 또는 네트워크 라우팅 문제

### 상황
서비스 이름 해석, 포트 설정, Service 라우팅이 잘못되어 애플리케이션 간 통신이 실패하는 경우입니다.

### 영향
DB, Redis, Kafka, 내부 서비스 연결 실패가 연쇄적으로 발생할 수 있습니다.

### 대응
- Service / Pod / Endpoint 상태 확인
- 환경변수와 포트 매핑 재검토
- readiness probe와 실제 연결 상태를 함께 확인

Kubernetes는 service discovery와 load balancing을 제공하지만, 설정이 잘못되면 오히려 연결 실패가 명확한 운영 이슈로 드러납니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 복구 전략
- Service 정의 수정
- 설정 재배포
- 연결 확인 후 트래픽 복구

---

## 10. 정산 배치/상태 전이 장애 시나리오

## 10.1 정산 중 일부 건만 실패

### 상황
`POST /api/v1/settlements/run` 또는 배치 실행 중 일부 정산 건은 성공하고 일부는 실패한 경우입니다.

### 영향
정산 전체를 하나의 성공/실패로 보기 어렵고, 항목별 상태 전이가 필요합니다.

### 대응
- 각 정산 레코드를 `READY -> PROCESSING -> COMPLETED/FAILED`로 개별 관리
- 실패 건은 `FAILED`로 남기고 재처리 대상에 포함
- 성공 건을 롤백하지 않고 부분 성공으로 기록

이 방식은 정산을 단순 CRUD가 아니라 상태 기반 비즈니스 흐름으로 다루는 PayFlow의 설계와 일치합니다.

### 복구 전략
- `FAILED` 건만 다시 실행
- 실패 사유 로깅
- 운영자는 부분 실패를 기준으로 후속 처리

---

## 10.2 승인 데이터는 있는데 정산 데이터가 생성되지 않음

### 상황
`payments.approved`는 정상 저장되었지만, `settlement-service`의 소비 실패나 발행 누락으로 `settlements` 레코드가 생성되지 않은 경우입니다.

### 영향
승인된 결제가 정산 대상에서 누락될 수 있습니다.

### 대응
- `payments`와 `settlements` 간 차집합 조회로 누락 건 탐지
- 이벤트 재처리 또는 정산 재생성 작업 수행
- DB 상태를 기준으로 복구

### 복구 전략
- 누락 승인 건을 재스캔하여 정산 생성
- 필요 시 특정 기간 배치 보정 작업 수행
- 이벤트 기반 구조라도 최종 검증은 DB 기준으로 수행

---

## 11. 운영자 체크리스트

장애가 발생했을 때 운영자는 아래 순서로 확인하는 것이 가장 효율적입니다.

### 11.1 결제 요청 문제일 때
1. `traceId` 확인
2. `Idempotency-Key` 확인
3. `payments` 테이블 조회
4. 동일 요청 재시도 여부 확인
5. 응답 실패인지, 저장 실패인지 구분

### 11.2 이벤트 누락 의심일 때
1. `payments` 상태 확인
2. Kafka 발행 로그 확인
3. consumer lag 확인
4. `ledger_entries`, `settlements` 생성 여부 확인
5. 재발행 또는 재처리 수행

### 11.3 배포 문제일 때
1. Pod 상태 확인
2. readiness/liveness probe 확인
3. ConfigMap / Secret 확인
4. 최근 rollout 이력 확인
5. 필요 시 rollback 수행

이 체크리스트는 “장애를 어디서부터 봐야 하는가”를 문서로 남겨둔다는 점에서 면접 설명에도 유용합니다.

---

## 12. 장애 시나리오 요약표

| 시나리오 | 영향 범위 | 기본 대응 | 복구 전략 |
|---|---|---|---|
| 잘못된 승인 요청 | 요청 단위 | 400 반환 | 요청 수정 후 재시도 |
| 동일 멱등키 동일 요청 | 요청 단위 | 기존 결과 반환 | 정상 재시도 처리 |
| 동일 멱등키 다른 요청 | 요청 단위 | 409 반환 | 새 키로 재요청 |
| 이미 취소된 결제 재취소 | 도메인 상태 | 409/422 반환 | 현재 상태 조회 |
| PostgreSQL 저장 실패 | 핵심 정합성 | 5xx 반환 | DB 복구 후 재시도 |
| Unique 충돌 | 데이터 무결성 | 충돌 감지 | 기존 데이터 재사용 또는 로직 수정 |
| Redis 장애 | 중복 방지 | 보수적 실패 | Redis 복구 후 재시도 |
| Kafka 발행 실패 | 후속 처리 | 누락 탐지 | 이벤트 재발행 |
| Kafka 소비 지연 | 비동기 처리 | backlog 유지 | consumer 복구 후 재처리 |
| 이벤트 중복 소비 | 원장/정산 | idempotent consumer | 중복 반영 방지 |
| Pod 비정상 종료 | 서비스 가용성 | 자동 재시작 | 원인 분석 후 재배포 |
| 잘못된 배포 | 운영 안정성 | probe 실패, rollback | 설정 수정 후 재배포 |

---

## 13. 다른 문서와의 연결

이 문서는 장애 관점을 중심으로 설명하며, 다른 문서와 다음처럼 연결됩니다.

- `README.md`: 프로젝트의 핵심 가치와 운영 시야
- `docs/architecture.md`: 장애가 발생하는 구조적 위치와 계층별 역할
- `docs/event-spec.md`: 어떤 이벤트가 누락·중복·순서 문제를 가질 수 있는지 설명
- `docs/api-spec.md`: 어떤 API가 어떤 오류 코드와 멱등성 규칙을 가지는지 설명
- `docs/erd.md`: 어떤 테이블과 제약 조건이 무결성과 복구에 기여하는지 설명
- `docs/local-run.md`: 장애를 로컬에서 어떻게 재현하고 점검할 수 있는지 설명

즉, README가 “왜 이 구조를 선택했는가”를 설명한다면, 이 문서는 “그 구조가 실패했을 때 어떻게 다룰 것인가”를 설명하는 역할을 합니다.

---

## 14. 한 문장 요약

PayFlow의 장애 대응 문서는 결제 승인·취소 API의 멱등성 보호, PostgreSQL 기반 최종 정합성, Kafka 기반 후속 처리 재시도, Kubernetes 기반 self-healing과 rollout/rollback을 중심으로 요청 계층부터 운영 계층까지의 실패 시나리오와 복구 전략을 일관된 구조로 정리한 문서입니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://www.postgresql.org/docs/current/ddl-constraints.html) [Source](https://kafka.apache.org/intro) [Source](https://kubernetes.io/docs/concepts/overview/)
