# docs/overview.md

## 1. 문서 목적

이 문서는 PayFlow 프로젝트 전체를 한눈에 이해하기 위한 인포그래픽 스타일 요약 문서입니다.  
README가 프로젝트의 첫인상을 제공하고, 각 세부 문서가 아키텍처·이벤트·API·ERD·장애·실행·배포·테스트를 개별적으로 설명한다면, 이 문서는 그 모든 내용을 하나의 시각적 흐름으로 압축해 보여주는 역할을 합니다.

PayFlow는 결제 승인, 결제 취소, 원장 기록, 정산 처리라는 핵심 도메인을 중심으로 구성되며, PostgreSQL은 최종 상태 저장소, Redis는 `Idempotency-Key` 기반 중복 요청 방지 계층, Kafka는 후속 처리 이벤트 계층, Kubernetes는 배포·운영 계층, Prometheus와 Grafana는 관측 계층으로 설명됩니다. Docker Compose는 로컬에서 다중 서비스를 재현 가능하게 실행하는 기반을 제공합니다. [Source](https://docs.docker.com/compose/) [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro) [Source](https://kubernetes.io/docs/concepts/overview/) [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)

---

## 2. 프로젝트 한눈에 보기

| 영역 | 핵심 메시지 | 대표 기술 |
|---|---|---|
| 도메인 | 결제 승인·취소·원장·정산 흐름을 설명할 수 있는 백엔드 포트폴리오 | Spring Boot, PostgreSQL |
| 안정성 | 같은 요청이 여러 번 와도 한 번만 처리되도록 보호 | Redis, Idempotency-Key |
| 확장성 | 승인 이후 후속 처리를 비동기로 분리 | Kafka |
| 재현성 | 누구나 같은 방식으로 로컬 실행 가능 | Docker Compose |
| 운영성 | 배포, 헬스체크, 롤링 업데이트, 롤백 설명 가능 | Kubernetes |
| 관측성 | 요청·이벤트·정산 흐름을 메트릭으로 추적 | Prometheus, Grafana |
| 품질 | 단위·통합·E2E 테스트와 CI/CD 자동화 | JUnit, Spring Boot Test, Testcontainers, GitHub Actions |

### 핵심 한 줄 요약

> **PayFlow는 결제·정산 도메인을 중심으로, Redis 기반 멱등성, Kafka 기반 이벤트 분리, Docker Compose 기반 재현성, Kubernetes 기반 배포·운영 시야까지 함께 보여주는 백엔드 포트폴리오입니다.**

---

## 3. 전체 구조도

```mermaid
flowchart LR
    Client[Client / API Consumer]

    subgraph App[Application Layer]
        PS[payment-service<br/>:8080]
        LS[ledger-service<br/>:8081]
        SS[settlement-service<br/>:8082]
    end

    subgraph Data[Data & Messaging]
        PG[(PostgreSQL)]
        RD[(Redis)]
        KF[(Kafka)]
    end

    subgraph Ops[Deployment & Observability]
        K8S[Kubernetes]
        PROM[Prometheus]
        GRAF[Grafana]
    end

    Client --> PS
    PS --> RD
    PS --> PG
    PS --> KF

    KF --> LS
    KF --> SS

    LS --> PG
    SS --> PG

    K8S --> PS
    K8S --> LS
    K8S --> SS

    PROM --> PS
    PROM --> LS
    PROM --> SS
    GRAF --> PROM
```

이 구조는 PayFlow의 핵심 메시지를 가장 압축적으로 보여줍니다.  
`payment-service`는 결제 승인과 취소 요청을 직접 처리하고, Redis로 중복 요청을 방지한 뒤, PostgreSQL에 상태를 저장하고, Kafka에 이벤트를 발행합니다. `ledger-service`와 `settlement-service`는 이 이벤트를 소비해 각자의 책임을 수행합니다. Kubernetes는 이 서비스를 운영 가능한 형태로 배포하고, Prometheus와 Grafana는 상태를 관찰하는 계층으로 연결됩니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro) [Source](https://kubernetes.io/docs/concepts/overview/) [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)

---

## 4. 핵심 플로우 요약

## 4.1 결제 승인 플로우

```mermaid
sequenceDiagram
    participant C as Client
    participant P as payment-service
    participant R as Redis
    participant DB as PostgreSQL
    participant K as Kafka
    participant L as ledger-service
    participant S as settlement-service

    C->>P: POST /api/v1/payments/approve + Idempotency-Key
    P->>R: 멱등 키 확인
    R-->>P: 신규 요청 / 기존 요청 판별
    P->>DB: payment 저장
    P->>R: 처리 결과 저장
    P->>K: payments.approved 발행
    P-->>C: 승인 응답 반환

    K-->>L: 이벤트 소비
    L->>DB: ledger_entries 기록

    K-->>S: 이벤트 소비
    S->>DB: settlements 생성
```

이 플로우는 PayFlow의 핵심 품질 축을 모두 담고 있습니다.  
API는 동기적으로 안전하게 처리되고, 같은 요청 재시도는 `Idempotency-Key`로 보호되며, 후속 원장/정산 처리는 Kafka로 분리됩니다. Kafka는 producer와 consumer를 느슨하게 연결하고, 이벤트를 내구성 있게 저장할 수 있어 이런 구조를 구현하기에 적합합니다. Stripe는 같은 idempotency key로 재시도할 때 최초 결과를 재사용하는 원칙을 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro)

---

## 4.2 멱등 재요청 플로우

```mermaid
flowchart TD
    A[같은 승인 요청 재전송] --> B{같은 Idempotency-Key 인가?}
    B -- 아니오 --> C[새 요청으로 처리]
    B -- 예 --> D{요청 본문도 동일한가?}
    D -- 예 --> E[기존 결과 재사용]
    D -- 아니오 --> F[409 Conflict 반환]
```

PayFlow는 “네트워크 오류 후 재시도”를 정상 시나리오로 봅니다.  
같은 `Idempotency-Key`와 같은 요청 본문이면 기존 결과를 재사용하고, 같은 키에 다른 본문이 들어오면 충돌로 처리합니다. Stripe도 동일한 원칙을 설명하며, 이런 규칙은 결제 시스템에서 중복 승인 방지의 핵심이 됩니다. [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 4.3 취소 및 정산 플로우

```mermaid
flowchart LR
    A[승인 완료 결제] --> B[취소 요청]
    B --> C[payment_cancellations 기록]
    C --> D[payments.cancelled 발행]
    D --> E[ledger-service 반대 기록]
    D --> F[settlement-service 보정 처리]

    A --> G[정산 대상 생성]
    G --> H[READY]
    H --> I[PROCESSING]
    I --> J[COMPLETED / FAILED]
```

취소는 단순 상태 변경이 아니라 별도 이력과 후속 반영을 갖는 도메인 사건으로 다룹니다.  
정산 또한 승인 직후 즉시 완료되는 것이 아니라, 독립된 상태 전이(`READY → PROCESSING → COMPLETED/FAILED`)를 가지는 흐름으로 설계합니다. 이 점이 PayFlow를 단순 CRUD 프로젝트와 구분하는 요소입니다.

---

## 5. 이벤트 & 데이터 맵

## 5.1 핵심 이벤트

| 이벤트 | Producer | Consumer | 의미 |
|---|---|---|---|
| `payments.approved` | `payment-service` | `ledger-service`, `settlement-service` | 결제 승인 완료 |
| `payments.cancelled` | `payment-service` | `ledger-service`, `settlement-service` | 결제 취소 완료 |
| `settlements.scheduled` | `settlement-service` | 확장 소비자 | 정산 대상 준비 |
| `settlements.completed` | `settlement-service` | 확장 소비자 | 정산 완료 |

Kafka는 이벤트를 topic에 저장하고, producer와 consumer를 분리하며, 같은 key를 가진 이벤트 순서를 유지하는 데 유리합니다. PayFlow는 `paymentId`나 `settlementId`를 key로 사용해 흐름 추적과 재처리를 설명하기 쉬운 구조를 취합니다. [Source](https://kafka.apache.org/intro)

## 5.2 핵심 테이블

| 테이블 | 역할 | 주 사용 서비스 |
|---|---|---|
| `payments` | 결제 승인 상태의 기준 테이블 | `payment-service` |
| `payment_cancellations` | 취소 이력 테이블 | `payment-service` |
| `ledger_entries` | 승인/취소에 대한 원장 기록 | `ledger-service` |
| `settlements` | 정산 대상 및 정산 상태 관리 | `settlement-service` |
| `idempotency_keys` | 멱등 요청 추적용 보조 테이블 | `payment-service` |

PostgreSQL은 primary key, unique constraint, foreign key를 통해 최종 정합성을 보장하는 Source of Truth 역할을 합니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

---

## 6. 배포 & 운영 요약

```mermaid
flowchart TB
    subgraph Deploy[Deployment Layer]
        D1[Deployment]
        D2[Service]
        D3[Ingress]
        D4[ConfigMap / Secret]
    end

    subgraph Health[Runtime Safety]
        H1[Readiness Probe]
        H2[Liveness Probe]
        H3[Startup Probe]
        H4[Rolling Update / Rollback]
    end

    subgraph Observe[Monitoring]
        M1[Prometheus]
        M2[Grafana]
    end

    D1 --> H1
    D1 --> H2
    D1 --> H3
    D1 --> H4
    H4 --> M1
    M1 --> M2
```

Kubernetes는 Service discovery, load balancing, automated rollouts/rollbacks, self-healing, Secret/ConfigMap 기반 설정 관리를 제공하므로, PayFlow를 “운영 가능한 구조”로 설명하기 좋습니다. Deployment는 Pod와 ReplicaSet에 대한 declarative update를 제공하고, RollingUpdate 전략과 rollout history를 통해 안정적인 배포와 롤백을 가능하게 합니다. [Source](https://kubernetes.io/docs/concepts/overview/) [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

Prometheus는 메트릭을 시계열로 수집·저장하고, Grafana는 이를 대시보드로 시각화합니다. PayFlow는 이 조합을 통해 API 상태, 이벤트 처리, 정산 흐름, Pod 건강 상태를 운영 관점에서 설명합니다. [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)

---

## 7. 테스트 & CI/CD 요약

```mermaid
flowchart LR
    A[Unit Tests] --> B[Integration Tests]
    B --> C[E2E Tests]
    C --> D[Build Image]
    D --> E[Deploy to K8s]
    E --> F[Rollout Status Check]
    F --> G[Smoke Test]
    G --> H[Monitoring]
```

PayFlow의 품질 전략은 **단위 테스트 → 통합 테스트 → E2E 테스트 → 배포 검증 → 운영 모니터링** 순서로 이어집니다.  
Spring Boot는 테스트 유틸리티와 `spring-boot-starter-test` 기반 테스트 구성을 제공하고, Testcontainers는 PostgreSQL·Kafka 같은 실제 의존 서비스를 컨테이너로 띄워 현실적인 통합 테스트를 가능하게 합니다. GitHub Actions는 workflow, jobs, steps 구조로 빌드·테스트·배포 파이프라인을 자동화할 수 있습니다. [Source](https://docs.spring.io/spring-boot/reference/testing/index.html) [Source](https://testcontainers.com/guides/testcontainers-container-lifecycle/) [Source](https://docs.github.com/en/actions/about-github-actions/understanding-github-actions)

### 테스트 레벨별 목적

| 레벨 | 검증 포인트 |
|---|---|
| Unit | 상태 전이, 검증기, 매퍼, 계산기 |
| Integration | PostgreSQL, Redis, Kafka 연동 |
| E2E | 승인 → 이벤트 → 원장 → 정산 흐름 |
| CI | 빌드, 테스트, 리포트 |
| CD | 이미지 배포, rollout, smoke test |

---

## 8. 핵심 지표 대시보드

## 8.1 비즈니스 지표

| 지표 | 의미 | 기대 시그널 |
|---|---|---|
| 승인 성공률 | 승인 요청 대비 성공 비율 | 안정적인 API 처리 |
| 취소 성공률 | 취소 요청 대비 성공 비율 | 상태 전이 일관성 |
| 멱등 재사용 비율 | 재시도 요청 비율 | 네트워크 재시도 패턴 파악 |
| 정산 완료율 | READY 대비 COMPLETED 비율 | 정산 파이프라인 건전성 |

## 8.2 시스템 지표

| 지표 | 의미 | 기대 시그널 |
|---|---|---|
| API p95 응답시간 | 사용자 체감 성능 | 급격한 지연 감지 |
| 5xx 비율 | 서버 오류 비율 | 배포/장애 조기 탐지 |
| Kafka 소비 지연 | 후속 처리 지연 정도 | consumer 병목 파악 |
| Pod restart count | 컨테이너 재시작 횟수 | 런타임 불안정성 감지 |
| Readiness 실패 수 | 트래픽 수신 불가 상태 | 새 버전 배포 품질 확인 |

Prometheus는 숫자 메트릭을 time series로 수집하고, Grafana는 이를 그래프와 대시보드로 전환하는 역할을 합니다. [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)

---

## 9. 문서 맵

```mermaid
flowchart TD
    O[overview.md] --> R[README.md]
    O --> A[architecture.md]
    O --> E[event-spec.md]
    O --> API[api-spec.md]
    O --> ERD[erd.md]
    O --> F[failure-scenarios.md]
    O --> L[local-run.md]
    O --> D[deployment.md]
    O --> T[testing.md]
```

### 문서별 역할

| 문서 | 역할 |
|---|---|
| [`README.md`](../README.md) | 프로젝트 개요와 첫인상 |
| [`docs/architecture.md`](./architecture.md) | 전체 구조와 설계 의도 |
| [`docs/event-spec.md`](./event-spec.md) | Kafka 이벤트 구조와 페이로드 |
| [`docs/api-spec.md`](./api-spec.md) | REST API 요청/응답 명세 |
| [`docs/erd.md`](./erd.md) | 데이터 모델과 관계 |
| [`docs/failure-scenarios.md`](./failure-scenarios.md) | 장애 시나리오와 복구 전략 |
| [`docs/local-run.md`](./local-run.md) | 로컬 실행과 검증 가이드 |
| [`docs/deployment.md`](./deployment.md) | Kubernetes 배포와 모니터링 |
| [`docs/testing.md`](./testing.md) | 테스트 전략과 CI/CD |

---

## 10. 읽는 순서 추천

### 처음 보는 사람
1. `README.md`
2. `docs/overview.md`
3. `docs/architecture.md`

### 구현을 보고 싶은 사람
1. `docs/api-spec.md`
2. `docs/event-spec.md`
3. `docs/erd.md`

### 운영 관점을 보고 싶은 사람
1. `docs/failure-scenarios.md`
2. `docs/deployment.md`
3. `docs/testing.md`

### 직접 돌려보고 싶은 사람
1. `README.md`
2. `docs/local-run.md`

---

## 11. 면접용 30초 요약

> PayFlow는 결제·정산 도메인을 중심으로 만든 백엔드 포트폴리오입니다.  
> 결제 승인과 취소는 Spring Boot + PostgreSQL로 정합성 있게 처리하고, Redis 기반 `Idempotency-Key`로 중복 요청을 방지했습니다. 승인 이후 원장과 정산은 Kafka 이벤트로 분리해 확장성을 설명할 수 있게 했고, Docker Compose로 로컬 재현성을 확보했습니다. 또한 Kubernetes 배포, Prometheus/Grafana 모니터링, 테스트와 GitHub Actions 기반 CI/CD까지 연결해 구현·안정성·운영 시야를 함께 보여주도록 구성했습니다. [Source](https://docs.docker.com/compose/) [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro) [Source](https://kubernetes.io/docs/concepts/overview/) [Source](https://prometheus.io/docs/introduction/overview/)

---

## 12. 한 문장 요약

PayFlow의 전체 문서 구조는 **결제·정산 도메인 구현**, **Redis 기반 멱등성**, **Kafka 기반 이벤트 분리**, **Docker Compose 기반 재현성**, **Kubernetes 기반 배포·운영**, **Prometheus/Grafana 기반 관측성**, **테스트 및 CI/CD 자동화**를 하나의 일관된 흐름으로 설명하도록 설계되어 있습니다. [Source](https://docs.docker.com/compose/) [Source](https://docs.stripe.com/api/idempotent_requests) [Source](https://kafka.apache.org/intro) [Source](https://kubernetes.io/docs/concepts/overview/) [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)
