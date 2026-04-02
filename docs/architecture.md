# docs/architecture.md

## 1. 문서 목적

이 문서는 PayFlow의 전체 구조를 한눈에 설명하기 위한 아키텍처 문서입니다.  
PayFlow는 결제·취소·원장·정산이라는 핵심 도메인을 중심에 두고, 안정성과 확장성을 단계적으로 붙여가며 설계한 백엔드 포트폴리오입니다. 핵심 비즈니스 로직은 Spring Boot + PostgreSQL로 구현하고, Redis로 중복 요청 방지(Idempotency)를 강화했으며, Kafka로 후속 처리를 비동기로 분리하고, Docker Compose와 Kubernetes로 실행 환경과 운영 관점까지 함께 보여주도록 구성했습니다. [Source](https://docs.docker.com/compose/) [Source](https://kafka.apache.org/intro) [Source](https://kubernetes.io/docs/concepts/overview/)

이 문서의 목적은 기술을 많이 나열하는 것이 아니라, **왜 이 구조를 선택했는지**, **각 기술이 어떤 문제를 해결하는지**, **프로젝트가 어떤 수준까지 완성되었는지**를 명확하게 전달하는 데 있습니다.

---

## 2. 아키텍처 요약

PayFlow의 아키텍처는 크게 다섯 가지 축으로 이해할 수 있습니다.

첫째, `payment-service`는 외부 요청이 처음 진입하는 핵심 서비스입니다. 결제 승인과 취소 요청을 받고, Redis를 사용해 `Idempotency-Key`를 확인한 뒤, PostgreSQL에 결제 상태를 기록합니다. 이 단계는 “같은 요청이 여러 번 들어와도 한 번만 처리되어야 한다”는 결제 시스템의 기본 안정성을 보여주는 구간입니다. Stripe도 API 멱등성 구현에서 `Idempotency-Key`를 핵심 패턴으로 설명하고 있습니다. [Source](https://docs.stripe.com/api/idempotent_requests)

둘째, PostgreSQL은 전체 시스템의 Source of Truth 역할을 합니다. 결제, 취소, 원장, 정산과 같은 핵심 상태는 모두 데이터베이스에 저장되며, unique constraint와 상태 전이를 통해 정합성을 유지합니다. 즉, Redis는 보조적인 보호 장치이고, 최종 정합성은 PostgreSQL이 책임지는 구조입니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

셋째, Kafka는 승인 완료 이후의 후속 작업을 분리하기 위한 이벤트 허브입니다. 결제 승인 직후 `payments.approved` 같은 이벤트를 발행하면, `ledger-service`와 `settlement-service`는 이를 소비하여 각자의 책임을 수행합니다. 이 구조는 서비스 간 결합도를 낮추고, 이후 재처리·확장·비동기 흐름을 설명하기 좋은 기반이 됩니다. [Source](https://kafka.apache.org/intro)

넷째, Docker Compose는 로컬 환경에서 PostgreSQL, Redis, Kafka, 애플리케이션을 함께 실행할 수 있게 하여 재현 가능한 개발 환경을 제공합니다. 포트폴리오 관점에서는 “내 PC에서만 되는 프로젝트”가 아니라 “누구나 같은 방식으로 실행 가능한 프로젝트”라는 점을 보여주는 중요한 요소입니다. [Source](https://docs.docker.com/compose/)

다섯째, Kubernetes는 PayFlow를 운영 가능한 형태로 확장하는 단계입니다. Deployment, Service, ConfigMap, Secret, health probe를 적용함으로써 단순 로컬 실행을 넘어 배포·복구·설정 분리·확장이라는 운영 관점까지 설명할 수 있습니다. [Source](https://kubernetes.io/docs/concepts/overview/)

---

## 3. 설계 원칙

### 3.1 도메인 중심 설계
PayFlow는 기술 데모가 아니라 결제·정산 도메인을 설명할 수 있는 구조를 목표로 했습니다. 따라서 설계의 중심은 “어떤 프레임워크를 썼는가”보다 “결제 승인, 취소, 원장 기록, 정산 상태 전이를 어떻게 나누고 연결했는가”에 있습니다.

### 3.2 정합성 우선
결제 시스템에서는 성능보다 먼저 중복 승인 방지와 상태 일관성이 중요합니다. PayFlow는 이 점을 보여주기 위해 Redis 기반 `Idempotency-Key` 확인과 PostgreSQL의 제약 조건 및 상태 저장을 함께 사용합니다. Redis는 빠른 중복 감지, PostgreSQL은 최종 정합성 보장이라는 역할 분리를 갖습니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

### 3.3 느슨한 결합과 확장성
후속 처리인 원장 기록과 정산 준비를 결제 요청 처리와 직접 묶지 않고 Kafka 이벤트로 분리했습니다. 이 구조는 서비스별 책임을 분리하고, 실패 복구나 소비자 추가 같은 확장 포인트를 자연스럽게 설명할 수 있게 해줍니다. [Source](https://kafka.apache.org/intro)

### 3.4 재현 가능한 실행 환경
실행 방법이 복잡하면 포트폴리오 전달력이 떨어집니다. PayFlow는 Docker Compose를 사용해 의존성을 표준화하고, 누구나 같은 환경에서 프로젝트를 실행할 수 있도록 구성합니다. [Source](https://docs.docker.com/compose/)

### 3.5 운영 시야 포함
단순 구현을 넘어 배포와 운영을 고려했다는 점을 보여주기 위해 Kubernetes 리소스를 별도로 구성합니다. 이를 통해 “코드를 짤 줄 안다”를 넘어 “서비스를 운영 가능한 형태로 배치할 수 있다”는 메시지를 전달합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

---

## 4. 전체 구조

```mermaid
flowchart LR
    Client[Client / API Consumer]

    subgraph App[Application Layer]
        PS[payment-service]
        LS[ledger-service]
        SS[settlement-service]
    end

    subgraph Infra[Infrastructure Layer]
        R[(Redis)]
        DB[(PostgreSQL)]
        K[(Kafka)]
    end

    Client --> PS
    PS --> R
    PS --> DB
    PS --> K

    K --> LS
    K --> SS

    LS --> DB
    SS --> DB
```

이 구조는 PayFlow의 핵심 메시지를 가장 단순하게 보여줍니다.  
사용자 요청은 `payment-service`로 들어오고, 이 서비스는 먼저 Redis에서 `Idempotency-Key`를 확인해 중복 요청을 차단합니다. 이후 PostgreSQL에 결제 상태를 저장하고, 필요한 경우 Kafka에 이벤트를 발행합니다. `ledger-service`와 `settlement-service`는 이 이벤트를 소비하여 원장 기록과 정산 준비를 비동기로 수행합니다. 이 흐름을 통해 PayFlow는 **도메인 처리 → 안정성 확보 → 후속 처리 분리 → 실행 환경 표준화 → 운영 확장**이라는 일관된 구조를 갖습니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)

---

## 5. 서비스별 역할

## 5.1 payment-service

`payment-service`는 결제 승인과 취소 요청을 처리하는 진입점입니다.  
이 서비스의 핵심 책임은 다음과 같습니다.

- 결제 승인 API 제공
- 결제 취소 API 제공
- `Idempotency-Key` 검증
- 결제 상태 저장
- 승인 완료 후 Kafka 이벤트 발행

이 서비스는 사용자 요청과 가장 가까운 곳에 있기 때문에, “빠르게 응답한다”보다 “중복 없이 안전하게 처리한다”가 더 중요합니다. 그래서 Redis와 PostgreSQL을 함께 사용합니다. Redis는 중복 요청을 빠르게 식별하고, PostgreSQL은 실제 결제 상태를 저장합니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://redis.io/blog/what-is-idempotency-in-redis/) [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

## 5.2 ledger-service

`ledger-service`는 회계성 이력을 관리하는 서비스입니다.  
결제 승인 또는 취소 이벤트를 받아 원장 엔트리를 기록하며, 승인과 취소에 따라 차변/대변 또는 이에 준하는 회계 추적 구조를 남깁니다.

이 서비스는 결제 요청의 응답 시간과 분리되어 있으므로, 결제 승인 API가 원장 처리까지 직접 기다릴 필요가 없습니다. 이 분리는 “동기식 API 처리”와 “후속 비즈니스 처리”를 나누는 구조적 장점으로 이어집니다. [Source](https://kafka.apache.org/intro)

## 5.3 settlement-service

`settlement-service`는 정산 대상 생성, 정산 실행, 정산 상태 전이를 담당합니다.  
결제 승인 이후 필요한 정산 데이터를 준비하고, 배치 또는 스케줄링된 작업을 통해 정산을 처리합니다.

포트폴리오 관점에서 이 서비스는 단순 CRUD를 넘어서 **상태 기반 비즈니스 흐름**을 설명할 수 있게 해줍니다. 예를 들어 `READY → PROCESSING → COMPLETED/FAILED` 같은 상태 전이는 정산 도메인의 운영적 특성을 잘 보여줍니다.

---

## 6. 데이터 저장 전략

## 6.1 PostgreSQL: 최종 정합성 저장소

PostgreSQL은 결제 시스템의 핵심 데이터를 저장하는 주 저장소입니다.

- `payments`
- `payment_cancellations`
- `ledger_entries`
- `settlements`
- 필요 시 `idempotency_keys`

이 데이터는 시스템의 실제 상태를 나타내며, 조회·재처리·감사 추적의 기준이 됩니다. 또한 unique constraint와 외래 키 등 데이터베이스 제약 조건을 통해 애플리케이션 레벨에서 놓칠 수 있는 중복이나 무결성 문제를 보완할 수 있습니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

## 6.2 Redis: 빠른 중복 요청 방지 장치

Redis는 PayFlow에서 범용 캐시가 아니라 **Idempotency 보호 장치**로 사용합니다.

- 요청 진입 시 `Idempotency-Key` 존재 여부 확인
- 처리 중 상태(`PROCESSING`) 기록
- 처리 완료 상태(`COMPLETED`) 기록
- TTL을 두어 일정 시간이 지나면 자동 만료

이 구조는 “클라이언트가 재시도했을 때 같은 요청이 다시 처리되지 않아야 한다”는 문제를 빠르게 해결하는 데 적합합니다. 다만 최종 결과는 PostgreSQL에 남기므로, Redis는 성능과 보호를 위한 보조 계층으로 위치시킵니다. [Source](https://redis.io/blog/what-is-idempotency-in-redis/) [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 7. 이벤트 기반 처리 전략

PayFlow는 모든 흐름을 처음부터 이벤트 기반으로 만들기보다, 핵심 도메인 로직은 동기 처리로 구현하고 후속 처리만 Kafka로 분리하는 방식을 택했습니다.  
이 선택은 포트폴리오 관점에서 현실적입니다. 먼저 결제 승인과 상태 저장을 안정적으로 구현하고, 그 다음 승인 완료 이벤트를 기준으로 원장 기록과 정산 준비를 나누면 기술 과시가 아니라 설계 의도를 설명하기 쉬워집니다.

주요 이벤트 예시는 다음과 같습니다.

- `payments.approved`
- `payments.cancelled`
- `settlements.scheduled`
- `settlements.completed`

이벤트는 서비스 간 직접 호출을 줄이고, 후속 소비자를 추가하기 쉽게 해줍니다. 예를 들어 나중에 알림 서비스, 감사 로그 서비스, 모니터링 파이프라인을 붙이더라도 기존 API 구조를 크게 바꾸지 않고 확장할 수 있습니다. [Source](https://kafka.apache.org/intro)

```mermaid
sequenceDiagram
    participant Client
    participant PaymentService
    participant Redis
    participant PostgreSQL
    participant Kafka
    participant LedgerService
    participant SettlementService

    Client->>PaymentService: 결제 승인 요청 + Idempotency-Key
    PaymentService->>Redis: Idempotency-Key 확인
    Redis-->>PaymentService: 신규 요청 확인
    PaymentService->>PostgreSQL: payment 저장
    PaymentService->>Redis: 처리 결과/상태 저장
    PaymentService->>Kafka: payments.approved 발행
    PaymentService-->>Client: 승인 응답 반환

    Kafka-->>LedgerService: payments.approved 소비
    LedgerService->>PostgreSQL: ledger_entries 기록

    Kafka-->>SettlementService: payments.approved 소비
    SettlementService->>PostgreSQL: settlements 준비
```

---

## 8. 요청 처리 흐름

## 8.1 결제 승인 흐름

결제 승인 요청이 들어오면 `payment-service`는 먼저 `Idempotency-Key`를 확인합니다.  
같은 키가 이미 처리 중이거나 완료된 상태라면 중복 처리를 막고 기존 결과 또는 중복 요청 응답을 반환합니다. 신규 요청이라면 PostgreSQL에 결제 정보를 저장하고, 성공 시 Kafka에 승인 이벤트를 발행합니다. 이 이벤트를 기준으로 `ledger-service`와 `settlement-service`가 각각 후속 작업을 수행합니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)

## 8.2 결제 취소 흐름

결제 취소 요청은 기존 승인 이력을 기준으로 처리됩니다.  
취소 가능 상태인지 검증한 뒤 취소 이력을 저장하고, 필요하다면 취소 이벤트를 발행하여 원장 반대 기록 또는 정산 보정 흐름으로 이어질 수 있습니다. 이 구조는 “승인만 되는 API”가 아니라 실제 결제 도메인에서 중요한 취소 시나리오까지 고려했다는 점을 보여줍니다.

## 8.3 정산 흐름

정산은 승인 완료 이후 바로 완료되는 작업이 아니라, 별도 서비스에서 상태를 관리하며 진행됩니다.  
이 구조는 정산을 단순 API 응답 안에 넣지 않고, 배치/재시도/실패 복구가 가능한 비즈니스 흐름으로 분리했다는 점에서 의미가 있습니다.

---

## 9. Docker Compose 기반 로컬 아키텍처

로컬 환경에서는 Docker Compose를 통해 PostgreSQL, Redis, Kafka와 같은 인프라를 함께 띄우고, 필요에 따라 애플리케이션도 컨테이너로 실행합니다.

```mermaid
flowchart TB
    subgraph Local[Local Environment]
        DC[Docker Compose]
        PG[(PostgreSQL Container)]
        RD[(Redis Container)]
        KF[(Kafka Container)]
        PS[payment-service]
        LS[ledger-service]
        SS[settlement-service]
    end

    DC --> PG
    DC --> RD
    DC --> KF
    PS --> PG
    PS --> RD
    PS --> KF
    LS --> KF
    LS --> PG
    SS --> KF
    SS --> PG
```

Docker Compose를 사용하는 이유는 단순히 “컨테이너를 써봤다”를 보여주기 위해서가 아닙니다.  
실행에 필요한 의존성을 하나의 구성으로 관리함으로써, 개발 환경을 표준화하고 팀원이나 면접관이 동일한 방식으로 프로젝트를 재현할 수 있게 만들기 위함입니다. [Source](https://docs.docker.com/compose/)

---

## 10. Kubernetes 기반 배포 확장

PayFlow는 로컬 개발 단계에서는 Docker Compose로 충분히 실행 가능하지만, 운영 관점까지 보여주기 위해 Kubernetes 배포 구조를 함께 설계합니다.

적용 대상은 다음과 같습니다.

- `Deployment`
- `Service`
- `ConfigMap`
- `Secret`
- readiness/liveness probe
- replica 구성
- rolling update 기반 배포

이 구성은 “컨테이너를 띄울 줄 안다”에서 끝나는 것이 아니라, **설정 분리**, **헬스 체크**, **장애 시 재시작**, **수평 확장** 같은 운영 기본기를 알고 있다는 점을 보여줍니다. Kubernetes는 서비스 디스커버리, 로드밸런싱, 자동 복구, 롤아웃/롤백 같은 운영 기능을 제공하며, PayFlow는 이를 포트폴리오 수준에서 이해하고 적용한 구조로 설계됩니다. [Source](https://kubernetes.io/docs/concepts/overview/)

```mermaid
flowchart LR
    Ingress[Ingress / External Access]
    subgraph K8s[Kubernetes Cluster]
        PSD[payment-service Deployment]
        LSD[ledger-service Deployment]
        SSD[settlement-service Deployment]
        CFG[ConfigMap / Secret]
        SVC[Services]
    end

    Ingress --> SVC
    SVC --> PSD
    SVC --> LSD
    SVC --> SSD
    CFG --> PSD
    CFG --> LSD
    CFG --> SSD
```

---

## 11. 장애 대응 관점

PayFlow는 단순 정상 흐름만 설명하지 않고, 장애 시 어떤 문제가 발생하고 어떻게 완화할지를 함께 다룹니다.

예를 들어 다음과 같은 시나리오를 고려합니다.

- 같은 결제 승인 요청이 여러 번 들어오는 경우
- Redis 장애로 `Idempotency-Key` 조회가 실패하는 경우
- PostgreSQL 저장 실패로 결제 상태가 확정되지 못하는 경우
- Kafka 발행 실패로 후속 처리 이벤트가 누락될 수 있는 경우
- 정산 처리 중 일부 배치가 실패하는 경우
- Kubernetes 배포 중 readiness probe 실패로 신규 Pod가 트래픽을 받지 못하는 경우

이 문서에서 중요한 점은 “모든 장애를 완벽하게 해결했다”가 아니라, **어떤 실패 지점을 알고 있으며**, **어떤 방식으로 완화·복구할지 설명할 수 있다**는 것입니다. 실제 상세 시나리오는 `docs/failure-scenarios.md`에서 다룹니다.

---

## 12. 문서와 코드의 연결 방식

PayFlow의 아키텍처 문서는 독립적인 설명서가 아니라, 다른 문서와 함께 하나의 흐름을 이룹니다.

- `README.md`: 프로젝트 전체 소개와 빠른 이해
- `docs/architecture.md`: 전체 구조와 설계 의도
- `docs/event-spec.md`: Kafka 이벤트 명세
- `docs/api-spec.md`: 결제/취소/정산 API 정의
- `docs/erd.md`: 데이터 모델 구조
- `docs/failure-scenarios.md`: 장애 대응과 재처리 전략
- `docs/local-run.md`: 로컬 실행 및 검증 절차

즉, README가 프로젝트의 첫인상을 담당한다면, 이 문서는 그 README에서 말한 내용을 더 구조적으로 풀어 설명하는 역할을 합니다.

---

## 13. 왜 이 아키텍처가 포트폴리오에 적합한가

PayFlow의 아키텍처는 과도하게 복잡하지 않으면서도, 백엔드 개발자로서 보여줘야 할 핵심 역량을 자연스럽게 담고 있습니다.

첫째, 결제·취소·원장·정산이라는 실제 비즈니스 흐름을 설명할 수 있습니다.  
둘째, Redis 기반 멱등성으로 안정성 문제를 다룰 수 있습니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://redis.io/blog/what-is-idempotency-in-redis/)

셋째, Kafka 기반 후속 처리 분리를 통해 이벤트 중심 사고와 확장 가능성을 설명할 수 있습니다. [Source](https://kafka.apache.org/intro)

넷째, Docker Compose를 통해 실행 재현성을 확보하고, Kubernetes로 운영 관점까지 확장했다는 점을 보여줄 수 있습니다. [Source](https://docs.docker.com/compose/) [Source](https://kubernetes.io/docs/concepts/overview/)

즉, 이 프로젝트는 단순 CRUD 포트폴리오가 아니라,  
**도메인 구현 + 안정성 확보 + 비동기 확장 + 실행 재현성 + 운영 시야**를 함께 설명할 수 있는 백엔드 포트폴리오 구조로 완성됩니다.

---

## 14. 한 문장 요약

PayFlow의 아키텍처는 Spring Boot와 PostgreSQL로 결제·정산 도메인의 정합성을 구현하고, Redis로 중복 요청을 방지하며, Kafka로 후속 처리를 비동기로 분리하고, Docker Compose와 Kubernetes로 재현 가능한 실행 환경과 운영 확장성까지 보여주는 구조입니다. [Source](https://docs.docker.com/compose/) [Source](https://kafka.apache.org/intro) [Source](https://kubernetes.io/docs/concepts/overview/)
