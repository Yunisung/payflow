# PayFlow

결제 승인, 취소, 원장 기록, 정산 배치를 중심으로 설계한 **결제/정산 백엔드 포트폴리오 프로젝트**입니다.

PayFlow는 단순한 CRUD API 구현에 그치지 않고, 실제 결제 도메인에서 중요하게 다뤄지는 **정합성, 중복 요청 방지, 후속 처리 분리, 실행 재현성, 배포/운영 관점**까지 함께 보여주는 것을 목표로 합니다.

---

## 1. 프로젝트 소개

### 1.1 PayFlow란?

PayFlow는 **결제 승인, 취소, 원장 기록, 정산 배치**를 중심으로 설계한 **결제/정산 백엔드 포트폴리오 프로젝트**입니다.

이 프로젝트는 단순한 CRUD API 구현에 그치지 않고, 실제 결제 도메인에서 중요하게 다뤄지는 다음 주제를 함께 보여주는 것을 목표로 합니다.

- 결제 승인/취소 상태 관리
- 원장 기록과 정산 흐름 분리
- 중복 요청 방지(Idempotency)
- 멀티 서비스 로컬 실행 환경 재현
- 이벤트 기반 후속 처리 구조
- 컨테이너 배포 및 운영 관점 확장

핵심 비즈니스 로직은 **Spring Boot + PostgreSQL** 기반으로 구현하고, **Redis**를 사용해 결제 API의 중복 요청 방지와 단기 상태 관리를 처리합니다. 또한 **Docker Compose**를 통해 전체 개발 환경을 누구나 동일하게 실행할 수 있도록 구성하고, **Kafka**를 통해 결제 승인 이후 원장 기록 및 정산 후속 처리를 비동기 이벤트 흐름으로 분리합니다. 마지막으로 **Kubernetes** 환경에서 Deployment, Service, ConfigMap, Secret, health probe를 적용하여 배포 및 운영 관점까지 함께 검증하는 것을 목표로 합니다. [Source](https://docs.docker.com/compose/) [Source](https://kafka.apache.org/intro) [Source](https://kubernetes.io/docs/concepts/overview/)

### 1.2 왜 이 프로젝트를 만들었는가?

실무에서 결제/정산 도메인은 단순히 “API가 동작하는가”보다, **정합성**, **중복 방지**, **재처리 가능성**, **운영 안정성**이 훨씬 중요합니다.  
PayFlow는 이러한 관점을 포트폴리오 수준에서 구조화해, “백엔드 API를 만들 수 있다”를 넘어서 **도메인 이해와 운영 감각을 함께 가진 백엔드 개발자**라는 점을 보여주기 위해 설계했습니다.

특히 이 프로젝트에서는 제가 기존에 깊게 다뤄보지 않았던 **Redis, Docker, Kafka, Kubernetes**를 단순히 기술 나열용으로 넣는 것이 아니라, 각각이 실제로 어떤 문제를 해결하는지 연결해서 적용하는 데 초점을 맞췄습니다.

- Redis: 결제 중복 요청 방지
- Docker: 실행 환경 재현성 확보
- Kafka: 승인 이후 비동기 후속 처리 분리
- Kubernetes: 배포와 운영 관점 검증

### 1.3 프로젝트 핵심 가치

#### 1) 도메인 중심 설계
결제 승인, 취소, 원장, 정산이라는 실제 업무 흐름을 기준으로 서비스를 나누고 상태 전이를 설계했습니다.

#### 2) 안정성
결제 API에서 중요한 Idempotency를 Redis 기반으로 구현하여, 동일 요청 재시도 시 중복 처리되지 않도록 설계했습니다. Stripe의 idempotent request 개념처럼, 핵심은 첫 요청의 결과를 저장하고 같은 키 재요청 시 같은 결과를 재사용하는 것입니다. [Source](https://docs.stripe.com/api/idempotent_requests)

#### 3) 재현 가능한 실행 환경
Docker Compose를 통해 애플리케이션, PostgreSQL, Redis, Kafka를 하나의 구성으로 정의하고 실행할 수 있도록 하여, 로컬 개발 환경 차이를 줄였습니다. Docker 공식 문서에서도 Compose는 멀티 컨테이너 애플리케이션을 정의하고 실행하는 도구로 설명합니다. [Source](https://docs.docker.com/compose/)

#### 4) 이벤트 기반 확장성
Kafka를 통해 결제 승인 이후 후속 처리(원장 기록, 정산 준비)를 비동기적으로 분리했습니다. Kafka 공식 문서는 event streaming을 publish, subscribe, durable storage, processing이 결합된 구조로 설명하며, 결제 및 금융 트랜잭션 처리 또한 대표적인 활용 사례로 제시합니다. [Source](https://kafka.apache.org/intro)

#### 5) 배포 및 운영 감각
Kubernetes 환경에서 서비스 배포, Service 연결, 설정 분리, health probe, replica 운영 등을 적용해 단순 개발 단계를 넘어선 운영 관점을 함께 검증합니다. Kubernetes 공식 문서는 service discovery, load balancing, rollout/rollback, self-healing, scaling을 주요 기능으로 설명합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

---

## 2. 아키텍처

### 2.1 전체 아키텍처 개요

PayFlow는 결제 승인 요청을 시작점으로, 결제 처리와 데이터 저장은 동기적으로 안정적으로 수행하고, 승인 이후 후속 처리(원장 기록, 정산 준비)는 이벤트 기반으로 분리하는 구조를 목표로 합니다.

즉,  
**핵심 정합성은 PostgreSQL 중심으로 보장하고**,  
**중복 요청 방지는 Redis로 빠르게 처리하며**,  
**후속 처리는 Kafka로 분리하고**,  
**실행 및 배포는 Docker/Kubernetes로 관리하는 구조**입니다.

```mermaid
flowchart LR
    Client[Client / Postman / curl] --> Pay[payment-service]

    Pay --> Redis[(Redis)]
    Pay --> PG[(PostgreSQL)]
    Pay --> Kafka[(Kafka Topic: payments.approved)]

    Kafka --> Ledger[ledger-service]
    Kafka --> Settlement[settlement-service]

    Ledger --> PG
    Settlement --> PG
```

### 2.2 서비스별 역할

#### payment-service
- 결제 승인 API 제공
- 결제 취소 API 제공
- `Idempotency-Key` 검증
- 결제 상태 관리
- 승인 완료 시 Kafka 이벤트 발행

#### ledger-service
- 결제 승인/취소 결과에 따라 원장 기록 생성
- 회계 추적용 데이터 관리
- Kafka 이벤트 소비 기반 후속 처리 담당

#### settlement-service
- 정산 대상 생성 및 조회
- 정산 배치 실행
- Kafka 이벤트 또는 DB 기준 정산 흐름 반영

### 2.3 저장소와 메시징 역할

#### PostgreSQL
PostgreSQL은 PayFlow의 **기준 저장소(source of truth)** 입니다.  
결제, 취소, 원장, 정산 같은 핵심 비즈니스 데이터는 모두 PostgreSQL에 저장되며, 데이터 정합성 보장의 중심 역할을 맡습니다.

#### Redis
Redis는 **보조 저장소**로 사용합니다.  
주요 목적은 결제 API에서 `Idempotency-Key` 기준으로 처리 상태를 확인하고, 이미 처리된 요청이면 저장된 결과를 재사용하도록 하는 것입니다. Redis의 빠른 인메모리 접근과 TTL 기반 관리 특성은 이러한 단기 상태 처리에 적합합니다. [Source](https://redis.io/solutions/use-cases/session-management/)

#### Kafka
Kafka는 **이벤트 기반 후속 처리 분리**를 위해 사용합니다.  
결제 승인 이후 `payments.approved` 이벤트를 발행하면, 이를 `ledger-service`와 `settlement-service`가 소비하여 각자의 책임에 맞는 처리를 수행합니다. Kafka는 publish, subscribe, durable storage, processing을 모두 제공하는 이벤트 스트리밍 플랫폼이며, 금융 트랜잭션과 이벤트 기반 아키텍처에 잘 맞는 구조를 제공합니다. [Source](https://kafka.apache.org/intro)

### 2.4 실행 환경 아키텍처

로컬 개발과 시연 환경에서는 Docker Compose를 사용해 전체 스택을 한 번에 실행합니다.

```mermaid
flowchart TB
    Compose[Docker Compose]
    Compose --> Pay[payment-service]
    Compose --> Ledger[ledger-service]
    Compose --> Settlement[settlement-service]
    Compose --> PG[(PostgreSQL)]
    Compose --> Redis[(Redis)]
    Compose --> Kafka[(Kafka)]
```

Docker Compose는 멀티 컨테이너 애플리케이션의 서비스, 네트워크, 볼륨을 하나의 YAML 파일로 정의하고 한 번에 시작/중지/로그 확인을 할 수 있게 해주므로, 포트폴리오 프로젝트의 재현성과 시연 편의성을 높이는 데 매우 적합합니다. [Source](https://docs.docker.com/compose/)

### 2.5 배포 아키텍처

배포 및 운영 관점 검증을 위해 Kubernetes 환경에서는 각 서비스를 Deployment와 Service로 관리합니다.

```mermaid
flowchart TB
    subgraph K8s[Kubernetes Cluster]
        PayD[payment-service Deployment]
        LedgerD[ledger-service Deployment]
        SettlementD[settlement-service Deployment]

        PayS[payment-service Service]
        LedgerS[ledger-service Service]
        SettlementS[settlement-service Service]

        Config[ConfigMap]
        Secret[Secret]
    end

    Config --> PayD
    Config --> LedgerD
    Config --> SettlementD

    Secret --> PayD
    Secret --> LedgerD
    Secret --> SettlementD

    PayD --> PayS
    LedgerD --> LedgerS
    SettlementD --> SettlementS
```

Kubernetes는 컨테이너화된 워크로드를 위한 오픈소스 플랫폼으로, 배포 자동화, 서비스 디스커버리, 롤링 업데이트, self-healing, 확장성 같은 운영 기능을 제공합니다. 이 프로젝트에서는 이러한 기능을 로컬 클러스터(kind 또는 k3d) 기준으로 적용해, “서비스를 만들었다”를 넘어서 “어떻게 배포하고 운영할 것인가”까지 함께 설명할 수 있도록 구성합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 2.6 요청 처리 흐름

PayFlow의 핵심 요청 흐름은 다음과 같습니다.

1. 클라이언트가 `payment-service`로 결제 승인 요청을 보냅니다.
2. `payment-service`는 Redis에서 `Idempotency-Key`를 확인하여 중복 요청 여부를 판단합니다.
3. 신규 요청이면 PostgreSQL에 결제 상태를 저장합니다.
4. 승인 완료 후 `payments.approved` 이벤트를 Kafka에 발행합니다.
5. `ledger-service`는 해당 이벤트를 소비해 원장 기록을 생성합니다.
6. `settlement-service`는 해당 이벤트를 기반으로 정산 대상 흐름을 이어갑니다.

```mermaid
sequenceDiagram
    participant C as Client
    participant P as payment-service
    participant R as Redis
    participant DB as PostgreSQL
    participant K as Kafka
    participant L as ledger-service
    participant S as settlement-service

    C->>P: 결제 승인 요청 + Idempotency-Key
    P->>R: 중복 요청 여부 확인
    alt 이미 처리된 요청
        R-->>P: 기존 결과 반환
        P-->>C: 기존 응답 재사용
    else 신규 요청
        P->>DB: 결제 승인 저장
        P->>K: payments.approved 발행
        K->>L: 이벤트 전달
        K->>S: 이벤트 전달
        L->>DB: 원장 기록 저장
        S->>DB: 정산 대상 반영
        P-->>C: 승인 응답 반환
    end
```

### 2.7 아키텍처 설계 의도

이 아키텍처는 다음 의도를 가지고 설계했습니다.

- **정합성은 단단하게**: 핵심 데이터는 PostgreSQL 중심으로 관리
- **중복 요청은 빠르게 차단**: Redis로 idempotency 처리
- **후속 처리는 느슨하게 분리**: Kafka 기반 이벤트 흐름
- **실행은 누구나 쉽게**: Docker Compose로 로컬 재현
- **배포는 운영 관점까지 고려**: Kubernetes로 서비스 배포 구조 검증

즉 PayFlow는 단순히 기술을 많이 붙인 프로젝트가 아니라,  
각 기술이 실제로 어떤 문제를 해결하는지 연결해서 보여주는 **실무형 백엔드 포트폴리오 구조**를 지향합니다.

---

## 3. 기술 스택

PayFlow의 기술 스택은 “기술을 많이 나열하는 것”보다,  
**각 기술이 실제로 어떤 문제를 해결하는지**가 드러나도록 구성했습니다.

핵심 비즈니스 로직은 **Spring Boot + PostgreSQL**로 구현하고,  
안정성, 실행 재현성, 비동기 확장성, 배포/운영 관점을 보강하기 위해  
**Redis, Docker, Kafka, Kubernetes**를 순차적으로 적용했습니다.

### 3.1 핵심 구현 스택

| 구분 | 기술 | 역할 |
| --- | --- | --- |
| Language | Java 21 | 백엔드 애플리케이션 구현 |
| Framework | Spring Boot | 결제/정산 API 및 서비스 로직 구현 |
| Database | PostgreSQL | 결제, 취소, 원장, 정산 데이터의 기준 저장소 |
| Cache / Temp State | Redis | Idempotency-Key 저장, 중복 요청 방지, 단기 상태 관리 |
| Messaging | Kafka | 승인 이후 후속 처리의 비동기 이벤트 전파 |
| Containerization | Docker | 서비스 실행 환경 표준화 |
| Local Orchestration | Docker Compose | 로컬 멀티 서비스 실행 |
| Deployment | Kubernetes | 서비스 배포, 설정 분리, health probe, replica 운영 |
| Build Tool | Gradle | 빌드 및 실행 |
| API Style | REST API | 클라이언트 연동 인터페이스 |
| Documentation | Markdown, Mermaid | 문서화 및 구조 시각화 |

### 3.2 기술별 도입 이유

#### Spring Boot + PostgreSQL
PayFlow의 핵심은 결제 승인, 취소, 원장 기록, 정산 흐름을 **정합성 있게 구현하는 것**입니다.  
이를 위해 비즈니스 로직은 Spring Boot로 작성하고, 핵심 데이터는 PostgreSQL에 저장합니다. PostgreSQL의 unique constraint는 특정 컬럼 또는 컬럼 조합의 중복을 막을 수 있어, 결제/정산 도메인에서 데이터 무결성과 중복 방지 설계를 설명할 때도 유용합니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

#### Redis
Redis는 PayFlow에서 **보조 저장소**로 사용합니다.  
주요 목적은 결제 API의 `Idempotency-Key`를 빠르게 저장하고 확인하여, 동일 요청이 재시도되더라도 중복 처리되지 않도록 만드는 것입니다. Redis의 빠른 인메모리 접근과 TTL 기반 상태 관리 특성은 이러한 단기 요청 상태 처리에 적합합니다. [Source](https://redis.io/solutions/use-cases/session-management/)

#### Docker / Docker Compose
Docker는 애플리케이션 실행 환경을 표준화하고, Docker Compose는 PostgreSQL, Redis, Kafka, 각 서비스를 하나의 구성으로 정의해 **누구나 동일한 방식으로 프로젝트를 실행할 수 있게** 합니다. Docker 공식 문서는 Compose를 멀티 컨테이너 애플리케이션을 정의하고 실행하는 도구로 설명합니다. [Source](https://docs.docker.com/compose/)

#### Kafka
Kafka는 승인 완료 이후 후속 처리를 **이벤트 기반으로 분리**하기 위해 사용합니다.  
예를 들어 `payment-service`가 `payments.approved` 이벤트를 발행하면, `ledger-service`와 `settlement-service`가 이를 소비하여 각자의 책임에 맞는 처리를 수행할 수 있습니다. Kafka 공식 문서는 event streaming을 publish, subscribe, durable storage, processing이 결합된 구조로 설명하며, 결제·금융 트랜잭션 처리 또한 대표 use case로 제시합니다. [Source](https://kafka.apache.org/intro)

#### Kubernetes
Kubernetes는 PayFlow를 단순히 “로컬에서 실행되는 프로젝트”가 아니라, **배포와 운영까지 고려한 프로젝트**로 보여주기 위해 도입합니다. Deployment, Service, ConfigMap, Secret, readiness/liveness probe, replica 운영을 통해 서비스 배포와 복구 관점을 검증할 수 있습니다. Kubernetes 공식 문서는 service discovery, load balancing, automated rollouts/rollbacks, self-healing, scaling을 주요 기능으로 설명합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 3.3 기술 스택 적용 단계

PayFlow는 아래와 같은 순서로 기술을 적용하는 구조를 가집니다.

```mermaid
flowchart LR
    A[Spring Boot + PostgreSQL] --> B[Redis]
    B --> C[Docker / Docker Compose]
    C --> D[Kafka]
    D --> E[Kubernetes]
```

- **1단계**: Spring Boot + PostgreSQL로 핵심 도메인 구현
- **2단계**: Redis로 중복 요청 방지 강화
- **3단계**: Docker Compose로 로컬 실행 환경 표준화
- **4단계**: Kafka로 승인 이후 후속 처리 분리
- **5단계**: Kubernetes로 배포 및 운영 관점 확장

### 3.4 핵심 어필 포인트

이 기술 스택의 핵심은 “기술을 많이 썼다”가 아니라,  
각 기술이 **실제 문제와 연결되어 있다**는 점입니다.

- Redis → 결제 API의 중복 요청 방지
- Docker → 누구나 같은 방식으로 실행 가능한 개발 환경
- Kafka → 원장/정산 후속 처리의 비동기 분리
- Kubernetes → 배포, 복구, 설정 분리, health check 등 운영 관점 검증

즉 PayFlow는 단순 백엔드 API 프로젝트가 아니라,  
**도메인 구현 + 안정성 + 실행 재현성 + 이벤트 기반 확장성 + 운영 감각**을 함께 보여주는 프로젝트를 목표로 합니다.

---

## 4. Quick Start

이 섹션은 PayFlow를 **가장 빠르게 실행하고 핵심 흐름을 확인하는 방법**을 안내합니다.

Quick Start의 목적은 다음과 같습니다.

- 프로젝트를 처음 보는 사람도 쉽게 실행할 수 있어야 함
- 결제 승인 → 중복 요청 방지 → 이벤트 발행 → 후속 처리 흐름을 빠르게 확인할 수 있어야 함
- 문서와 실제 실행 방식이 일치해야 함

### 4.1 사전 준비

아래 도구가 설치되어 있어야 합니다.

- Java 21
- Docker
- Docker Compose
- Git

환경 확인 예시:

```bash
java -version
docker --version
docker compose version
git --version
```

### 4.2 프로젝트 실행 방식

PayFlow는 두 가지 방식으로 실행할 수 있습니다.

#### 방식 A. 로컬 개발 모드
- PostgreSQL, Redis, Kafka는 Docker Compose로 실행
- Spring Boot 애플리케이션은 IDE 또는 Gradle로 직접 실행

이 방식은 디버깅과 개발에 유리합니다.

#### 방식 B. 전체 컨테이너 모드
- 애플리케이션과 인프라를 모두 Docker Compose로 실행

이 방식은 시연과 재현성 확인에 유리합니다.

Docker Compose는 멀티 컨테이너 애플리케이션의 서비스, 네트워크, 볼륨을 하나의 YAML 파일로 정의하고 관리하는 데 적합합니다. [Source](https://docs.docker.com/compose/)

### 4.3 빠른 실행 순서

#### 1) 저장소 클론

```bash
git clone <repository-url>
cd payflow
```

#### 2) 인프라 기동

PostgreSQL, Redis, Kafka를 먼저 실행합니다.

```bash
docker compose up -d postgres redis kafka
```

컨테이너 상태 확인:

```bash
docker ps
```

정상이라면 아래 구성요소가 실행 중이어야 합니다.

- PostgreSQL
- Redis
- Kafka

#### 3) 애플리케이션 실행

로컬 개발 모드에서는 각 서비스를 별도로 실행합니다.

```bash
./gradlew :payment-service:bootRun
./gradlew :ledger-service:bootRun
./gradlew :settlement-service:bootRun
```

서비스별 기본 포트 예시:

- `payment-service`: `8080`
- `ledger-service`: `8081`
- `settlement-service`: `8082`

### 4.4 헬스체크

서비스가 정상 기동되었는지 확인합니다.

```bash
curl http://localhost:8080/actuator/health
curl http://localhost:8081/actuator/health
curl http://localhost:8082/actuator/health
```

정상 응답 예시:

```json
{
  "status": "UP"
}
```

### 4.5 첫 번째 테스트: 결제 승인

아래 요청은 결제 승인 API를 호출하는 예시입니다.

```bash
curl -X POST http://localhost:8080/api/v1/payments/approve \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-approve-001" \
  -d '{
    "orderId":"ORD-20260401-0001",
    "userId":"USER-1001",
    "amount":129000,
    "currency":"KRW",
    "method":"CARD"
  }'
```

예상 결과:
- `payment-service`가 요청을 처리
- Redis에 `Idempotency-Key`가 저장됨
- PostgreSQL에 결제 데이터가 저장됨
- Kafka에 `payments.approved` 이벤트가 발행됨
- `ledger-service` / `settlement-service`가 후속 처리를 수행함

Stripe의 idempotent request 개념처럼, 핵심은 동일 키 재요청 시 같은 요청을 다시 처리하지 않도록 하는 것입니다. [Source](https://docs.stripe.com/api/idempotent_requests)

### 4.6 두 번째 테스트: 동일 요청 재호출

같은 요청을 같은 `Idempotency-Key`로 다시 보내면,  
중복 승인이 발생하지 않고 기존 결과를 재사용하거나 중복 처리 방지 응답을 반환해야 합니다.

```bash
curl -X POST http://localhost:8080/api/v1/payments/approve \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-approve-001" \
  -d '{
    "orderId":"ORD-20260401-0001",
    "userId":"USER-1001",
    "amount":129000,
    "currency":"KRW",
    "method":"CARD"
  }'
```

이 테스트는 PayFlow에서 Redis를 왜 사용하는지 가장 직관적으로 보여주는 예시입니다.

### 4.7 세 번째 테스트: 결제 취소

```bash
curl -X POST http://localhost:8080/api/v1/payments/pay_001/cancel \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-cancel-001" \
  -d '{
    "reason":"USER_REQUEST"
  }'
```

### 4.8 네 번째 테스트: 정산 실행

```bash
curl -X POST http://localhost:8082/api/v1/settlements/run \
  -H "Content-Type: application/json" \
  -d '{
    "settlementDate":"2026-04-02"
  }'
```

### 4.9 로그 및 데이터 확인

#### PostgreSQL 확인

```bash
docker exec -it payflow-postgres psql -U payflow -d payflow
```

예시 조회:

```sql
select * from payments order by created_at desc;
select * from ledger_entries order by created_at desc;
select * from settlements order by created_at desc;
```

#### Redis 확인

```bash
docker exec -it payflow-redis redis-cli
```

예시 조회:

```text
KEYS *
TTL idem:approve:pay-approve-001
GET idem:approve:pay-approve-001
```

#### Kafka 확인

Kafka consumer 로그 또는 CLI를 통해 `payments.approved` 이벤트 발행 여부를 확인합니다.

### 4.10 Kubernetes 실행(선택)

Quick Start의 기본 범위는 Docker Compose 기준이지만,  
배포 관점 시연이 필요하다면 Kubernetes 환경에서도 실행할 수 있습니다.

예시 흐름:

```bash
kubectl apply -f k8s/
kubectl get pods
kubectl get svc
```

Kubernetes는 컨테이너 배포, 서비스 연결, 자동 복구, 설정 분리 같은 운영 기능을 제공하므로, PayFlow를 “개발 프로젝트”에서 “배포 가능한 프로젝트”로 확장하는 역할을 합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 4.11 추천 확인 순서

처음 실행하는 경우 아래 순서를 권장합니다.

1. Docker Compose로 PostgreSQL / Redis / Kafka 기동
2. `payment-service` 실행
3. 결제 승인 API 호출
4. 동일 `Idempotency-Key` 재호출
5. Redis 상태 확인
6. Kafka 이벤트 발행 확인
7. `ledger-service`, `settlement-service` 반영 확인
8. 필요 시 Kubernetes 배포 검증

### 4.12 더 자세한 실행 문서

Quick Start는 가장 빠른 실행 흐름만 설명합니다.  
더 자세한 환경 변수, 트러블슈팅, DB/Redis/Kafka 확인 절차는 아래 문서를 참고합니다.

- [`docs/local-run.md`](./docs/local-run.md)
- [`docs/api-spec.md`](./docs/api-spec.md)
- [`docs/failure-scenarios.md`](./docs/failure-scenarios.md)

### 4.13 정리

PayFlow의 Quick Start는 단순히 “서버를 띄우는 절차”가 아니라,  
다음 흐름을 짧은 시간 안에 검증할 수 있도록 구성되어 있습니다.

- 결제 승인
- Redis 기반 중복 요청 방지
- Kafka 기반 이벤트 발행
- 원장/정산 후속 처리
- Docker Compose 기반 재현 가능한 실행 환경
- Kubernetes 기반 배포 확장 가능성

즉, Quick Start만 실행해도 PayFlow의 핵심 가치인  
**도메인 구현 + 안정성 + 확장성 + 운영 관점**을 빠르게 확인할 수 있습니다.

---

## 5. 주요 기능

PayFlow의 기능은 단순히 “API 몇 개를 제공한다”는 수준이 아니라,  
**결제/정산 도메인에서 실제로 중요하게 다뤄지는 흐름과 안정성 포인트를 함께 보여주는 것**에 초점을 맞추고 있습니다.

### 5.1 결제 승인 API

PayFlow의 시작점은 결제 승인 요청입니다.  
클라이언트가 결제 요청을 보내면 `payment-service`가 이를 수신하고, 요청 유효성 검증과 중복 요청 확인을 거쳐 결제 상태를 저장합니다.

핵심 포인트는 다음과 같습니다.

- 결제 승인 요청 수신
- 주문 정보, 사용자 정보, 금액, 통화, 결제 수단 처리
- 승인 결과 저장
- 승인 완료 후 후속 처리 트리거

이 기능은 프로젝트 전체에서 가장 중요한 진입점이며,  
이후 원장 기록, 정산 대상 생성, 이벤트 발행까지 연결되는 기준 흐름이 됩니다.

### 5.2 결제 취소 API

결제 도메인에서는 승인만큼이나 취소 흐름도 중요합니다.  
PayFlow는 승인된 결제에 대해 취소 요청을 처리하고, 취소 이력과 상태 전이를 명확하게 관리합니다.

핵심 포인트는 다음과 같습니다.

- 승인된 결제에 대한 취소 요청 처리
- 이미 취소된 결제의 중복 취소 방지
- 취소 이력 저장
- 원장 반대 기록 및 정산 제외 흐름 연계

이 기능을 통해 단순 승인 중심 구조가 아니라,  
**상태 전이와 예외 처리까지 고려한 결제 흐름**을 보여줄 수 있습니다.

### 5.3 Redis 기반 중복 요청 방지(Idempotency)

PayFlow에서 Redis는 캐시보다도 **중복 요청 방지용 보조 저장소**로 더 중요한 역할을 합니다.  
결제 API는 네트워크 재시도, 사용자 중복 클릭, 클라이언트 재호출 같은 상황이 자주 발생할 수 있기 때문에, 동일 요청이 여러 번 처리되지 않도록 보호 장치가 필요합니다.

이 프로젝트에서는 `Idempotency-Key`를 기준으로 요청을 식별하고, Redis에 처리 상태와 결과를 저장하여 다음과 같은 흐름을 구현합니다.

- 동일 키의 신규 요청인지 확인
- 처리 중인 요청인지 확인
- 이미 처리된 요청이면 기존 결과 재사용
- 동일 키에 다른 요청 바디가 들어오면 충돌 처리
- TTL 기반으로 단기 상태 자동 만료

이 기능은 PayFlow에서 **안정성**을 가장 직접적으로 보여주는 포인트 중 하나입니다.  
Stripe의 idempotent request 개념처럼, 핵심은 같은 요청이 재시도되더라도 같은 결과를 보장하는 것입니다. [Source](https://docs.stripe.com/api/idempotent_requests)

### 5.4 원장 기록(Ledger) 처리

결제 도메인에서 “승인되었다”는 사실만 저장하는 것은 충분하지 않습니다.  
실제 업무에서는 승인과 취소에 따라 어떤 회계적 기록이 남는지도 중요합니다.  
PayFlow는 `ledger-service`를 통해 결제 승인/취소 결과에 대응하는 원장 기록을 생성합니다.

핵심 포인트는 다음과 같습니다.

- 승인 시 원장 기록 생성
- 취소 시 반대 원장 기록 생성
- 정산 기준 데이터 제공
- 회계 추적을 위한 이력 관리

이 기능은 프로젝트가 단순 결제 API가 아니라,  
**결제 이후의 후속 도메인 흐름까지 이해하고 있다**는 점을 보여줍니다.

### 5.5 정산 대상 생성 및 정산 배치

결제 시스템에서 정산은 단순한 목록 조회가 아니라,  
승인된 거래를 기준으로 정산 대상 건을 만들고, 상태를 바꾸고, 실패 시 재시도 가능성을 고려해야 하는 흐름입니다.

PayFlow의 `settlement-service`는 다음 기능을 담당합니다.

- 정산 대상 조회
- 정산 실행
- 정산 상태 전이 관리
- 실패 건 재처리 기반 제공

정산 상태는 예를 들어 아래와 같이 관리할 수 있습니다.

- `READY`
- `PROCESSING`
- `COMPLETED`
- `FAILED`

이 기능을 통해 단순 승인/취소를 넘어서,  
**배치 처리와 후속 운영 흐름까지 설계한 프로젝트**라는 점을 어필할 수 있습니다.

### 5.6 Kafka 기반 승인 이벤트 전파

PayFlow는 결제 승인 이후의 후속 처리를 Kafka 기반 이벤트 흐름으로 분리합니다.  
예를 들어 `payment-service`가 승인 완료 후 `payments.approved` 이벤트를 발행하면, `ledger-service`와 `settlement-service`가 이를 소비하여 각자의 책임에 맞는 처리를 수행할 수 있습니다.

핵심 포인트는 다음과 같습니다.

- 승인 완료 시 이벤트 발행
- 서비스 간 직접 호출 의존도 완화
- 원장/정산 후속 처리 분리
- 비동기 확장 구조 마련

Kafka는 publish, subscribe, durable storage, processing을 결합한 이벤트 스트리밍 플랫폼이며, 실시간 결제·금융 트랜잭션 처리 또한 대표적인 활용 사례 중 하나입니다. [Source](https://kafka.apache.org/intro)

이 기능은 PayFlow를 단순한 동기식 API 프로젝트가 아니라,  
**이벤트 기반 확장성을 고려한 백엔드 포트폴리오**로 만들어주는 핵심 요소입니다.

### 5.7 Docker Compose 기반 로컬 실행 환경

프로젝트가 좋아 보여도 실행이 어렵다면 포트폴리오 설득력이 크게 떨어집니다.  
PayFlow는 Docker Compose를 사용해 PostgreSQL, Redis, Kafka, 각 서비스를 하나의 실행 환경으로 정의하여, 누구나 비슷한 방식으로 로컬에서 프로젝트를 재현할 수 있도록 구성합니다.

핵심 포인트는 다음과 같습니다.

- 멀티 서비스 실행 환경 표준화
- 데이터 저장소 및 메시징 환경 포함
- 로컬 개발/시연 절차 단순화
- 환경 차이 최소화

Docker 공식 문서에서도 Compose는 멀티 컨테이너 애플리케이션을 정의하고 실행하는 핵심 도구로 설명합니다. [Source](https://docs.docker.com/compose/)

이 기능은 PayFlow가 단순히 “코드만 있는 저장소”가 아니라,  
**실제로 실행 가능한 프로젝트**라는 점을 보여줍니다.

### 5.8 Kubernetes 기반 배포 구조 검증

PayFlow는 로컬 실행 환경에서 끝나지 않고, Kubernetes를 통해 배포와 운영 관점까지 확장할 수 있도록 설계합니다.

Kubernetes 환경에서는 다음 요소를 적용할 수 있습니다.

- Deployment
- Service
- ConfigMap
- Secret
- readiness / liveness probe
- replica 운영
- rolling update / restart

Kubernetes는 컨테이너화된 워크로드에 대해 service discovery, load balancing, rollout/rollback, self-healing, scaling 같은 기능을 제공합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

이 기능은 PayFlow를 단순 개발 프로젝트가 아니라,  
**배포와 운영을 함께 고려한 백엔드 포트폴리오**로 보이게 합니다.

### 5.9 장애 대응과 재처리 관점

PayFlow는 정상 흐름만 다루지 않고, 장애와 예외 상황도 함께 고려합니다.

예를 들면 다음과 같은 시나리오를 다룹니다.

- 동일 `Idempotency-Key` 중복 요청
- 이미 취소된 결제 재취소
- Redis 장애 시 중복 요청 방지 전략
- Kafka 소비 지연 또는 후속 처리 실패
- 정산 배치 중단 및 재실행
- DB 연결 실패 또는 외부 연동 실패

이 프로젝트에서 중요한 점은 “모든 장애를 완벽히 해결했다”가 아니라,  
**어떤 장애가 발생할 수 있고, 어떻게 대응할지를 설계 문서와 구현 포인트로 설명할 수 있다**는 것입니다.

### 5.10 핵심 기능 요약

PayFlow의 주요 기능은 다음 한 줄로 요약할 수 있습니다.

> 결제 승인과 취소를 안전하게 처리하고, Redis로 중복 요청을 방지하며, Kafka로 후속 처리를 분리하고, Docker와 Kubernetes를 통해 실행과 배포까지 설명 가능한 구조를 갖춘 결제/정산 백엔드 프로젝트

즉 PayFlow는 다음 가치를 함께 보여줍니다.

- 도메인 이해
- 안정성
- 재현 가능한 실행 환경
- 이벤트 기반 확장성
- 배포 및 운영 감각

---

## 6. 문서 목록

PayFlow는 코드만으로 프로젝트를 설명하지 않습니다.  
실제 포트폴리오에서는 **왜 이렇게 설계했는지**, **어떤 흐름으로 동작하는지**, **어떻게 실행하고 검증하는지**까지 문서로 함께 보여주는 것이 중요합니다.

따라서 README 외에도 아래 문서를 함께 제공합니다.

### 6.1 문서 구성 개요

| 문서 | 설명 |
| --- | --- |
| `README.md` | 프로젝트 개요, 아키텍처, 기술 스택, 빠른 실행 가이드 |
| `docs/architecture.md` | 전체 서비스 구조, 저장소 역할, 이벤트 흐름, 배포 관점 설명 |
| `docs/event-spec.md` | Kafka 이벤트 명세 및 서비스 간 이벤트 계약 정의 |
| `docs/api-spec.md` | 결제 승인/취소/정산 관련 REST API 명세 |
| `docs/erd.md` | 결제, 취소, 원장, 정산 중심의 데이터 모델 정의 |
| `docs/failure-scenarios.md` | 장애 유형, 중복 요청, 재처리, 운영 관점 대응 전략 정리 |
| `docs/local-run.md` | 로컬 실행 절차, 환경 변수, 검증 방법, 트러블슈팅 정리 |

### 6.2 `README.md`

README는 프로젝트의 **첫 인상**을 담당하는 문서입니다.  
처음 이 저장소를 보는 사람도 아래 내용을 빠르게 이해할 수 있도록 구성합니다.

- 프로젝트가 무엇인지
- 왜 만들었는지
- 어떤 기술을 썼는지
- 전체 구조가 어떻게 생겼는지
- 어떻게 실행하는지
- 무엇을 검증할 수 있는지

즉 README는 PayFlow의 **입구 문서**입니다.

### 6.3 `docs/architecture.md`

이 문서는 PayFlow의 전체 아키텍처를 가장 자세히 설명합니다.

주요 내용:
- 서비스별 역할
- PostgreSQL / Redis / Kafka의 책임 분리
- 승인 → 이벤트 발행 → 원장/정산 후속 처리 흐름
- Docker Compose 기반 실행 구조
- Kubernetes 기반 배포 구조

이 문서는 면접에서 “왜 이렇게 나눴는가?”, “왜 Kafka를 붙였는가?”, “Redis는 왜 필요한가?” 같은 질문에 답하는 근거 문서가 됩니다.

### 6.4 `docs/event-spec.md`

이 문서는 Kafka 기반 이벤트 계약을 정의합니다.

예를 들면 다음과 같은 내용을 담습니다.

- `payments.approved`
- `payments.cancelled`
- 이벤트 payload 구조
- event key 기준
- 소비 서비스
- 중복 소비 또는 재처리 고려 사항

Kafka는 이벤트를 publish, subscribe, store, process 할 수 있는 이벤트 스트리밍 플랫폼이기 때문에, 서비스 간 책임 분리를 설명할 때 이벤트 명세 문서가 중요합니다. [Source](https://kafka.apache.org/intro)

### 6.5 `docs/api-spec.md`

이 문서는 PayFlow의 REST API를 정의합니다.

주요 내용:
- 결제 승인 API
- 결제 취소 API
- 결제 조회 API
- 정산 조회/실행 API
- 공통 헤더
- `Idempotency-Key` 사용 규칙
- 응답 예시 및 에러 응답 예시

특히 이 문서는 “중복 요청 방지를 어떤 방식으로 API 수준에서 노출하는가”를 보여주는 데 중요합니다.

### 6.6 `docs/erd.md`

이 문서는 PayFlow의 데이터 모델을 설명합니다.

주요 대상:
- `payments`
- `payment_cancellations`
- `ledger_entries`
- `settlements`
- 필요 시 `idempotency_keys`

핵심 목적은 다음과 같습니다.

- 어떤 데이터가 기준 저장소(PostgreSQL)에 남는지 설명
- 결제/취소/원장/정산의 관계를 구조적으로 보여줌
- 상태 전이와 정합성 설계를 뒷받침

PostgreSQL의 제약조건과 unique constraint 개념은 데이터 무결성과 중복 방지 설계를 설명하는 데 중요한 기반이 됩니다. [Source](https://www.postgresql.org/docs/current/ddl-constraints.html)

### 6.7 `docs/failure-scenarios.md`

이 문서는 정상 흐름이 아닌, 장애와 예외 상황을 정리한 문서입니다.

예를 들어 다음을 다룹니다.

- 동일 키 중복 요청
- 이미 취소된 결제 재취소
- Redis 장애
- Kafka 후속 처리 실패
- 정산 배치 중단
- DB 연결 실패

이 문서가 중요한 이유는,  
프로젝트가 단순히 “잘 될 때만 동작하는 데모”가 아니라,  
**어떤 문제가 생길 수 있고 어떻게 대응할 것인지 고민한 결과물**임을 보여주기 때문입니다.

### 6.8 `docs/local-run.md`

이 문서는 PayFlow를 실제로 로컬에서 실행하는 방법을 설명합니다.

주요 내용:
- 사전 준비 도구
- Docker Compose 실행 절차
- PostgreSQL / Redis / Kafka 실행 방법
- 서비스 실행 방법
- curl 테스트 예시
- DB / Redis 확인 방법
- 트러블슈팅

README의 Quick Start가 가장 빠른 진입 문서라면,  
`local-run.md`는 **실제 검증과 개발용 상세 실행 문서**라고 볼 수 있습니다.

### 6.9 문서 구성의 의도

PayFlow의 문서 구조는 아래 질문에 각각 답할 수 있도록 설계했습니다.

- README → 이 프로젝트가 무엇인가?
- architecture.md → 왜 이렇게 설계했는가?
- event-spec.md → 서비스 간 이벤트 계약은 무엇인가?
- api-spec.md → API는 어떻게 호출하는가?
- erd.md → 데이터는 어떻게 저장되는가?
- failure-scenarios.md → 장애 상황은 어떻게 다루는가?
- local-run.md → 실제로 어떻게 실행하는가?

즉 문서 전체를 합치면,  
**코드 + 설계 + 실행 + 운영 관점**이 하나의 포트폴리오로 연결되도록 구성한 것입니다.

### 6.10 문서 활용 방법

처음 보는 사람에게는 아래 순서로 읽는 것을 권장합니다.

1. `README.md`
2. `docs/architecture.md`
3. `docs/local-run.md`
4. `docs/api-spec.md`
5. `docs/event-spec.md`
6. `docs/erd.md`
7. `docs/failure-scenarios.md`

이 순서대로 보면,
프로젝트 개요 → 구조 이해 → 실행 방법 → API → 이벤트 → 데이터 모델 → 장애 대응  
흐름으로 자연스럽게 이해할 수 있습니다.

### 6.11 정리

PayFlow의 문서 세트는 단순 보조 자료가 아니라,  
프로젝트 자체를 완성하는 중요한 일부입니다.

즉 이 프로젝트는

- 코드만 있는 저장소가 아니라
- 실행 가능한 저장소이며
- 설계 의도를 설명할 수 있고
- 이벤트 흐름과 데이터 모델을 보여줄 수 있으며
- 장애 대응과 운영 관점까지 정리된

**문서화된 백엔드 포트폴리오 프로젝트**

를 목표로 합니다.

---

## 7. 프로젝트 구조

PayFlow는 단순히 소스코드만 모아둔 저장소가 아니라,  
**서비스 코드 + 실행 환경 + 배포 리소스 + 설계 문서**가 하나의 흐름으로 연결되도록 구성합니다.

즉 저장소 구조 자체가 다음 질문에 답할 수 있도록 설계되어 있습니다.

- 어디에 어떤 서비스 코드가 있는가?
- 어떻게 실행하는가?
- 배포 리소스는 어디에 있는가?
- 아키텍처와 API 문서는 어디에서 확인하는가?
- 면접이나 포트폴리오 리뷰 시 어떤 순서로 보여줄 것인가?

### 7.1 전체 구조 예시

```text
payflow/
├─ README.md
├─ docker-compose.yml
├─ .github/
│  └─ workflows/
│     └─ ci.yml
├─ docs/
│  ├─ architecture.md
│  ├─ event-spec.md
│  ├─ api-spec.md
│  ├─ erd.md
│  ├─ failure-scenarios.md
│  └─ local-run.md
├─ payment-service/
│  ├─ Dockerfile
│  ├─ build.gradle
│  └─ src/
├─ ledger-service/
│  ├─ Dockerfile
│  ├─ build.gradle
│  └─ src/
├─ settlement-service/
│  ├─ Dockerfile
│  ├─ build.gradle
│  └─ src/
├─ k8s/
│  ├─ namespace.yaml
│  ├─ payment-deployment.yaml
│  ├─ payment-service.yaml
│  ├─ ledger-deployment.yaml
│  ├─ ledger-service.yaml
│  ├─ settlement-deployment.yaml
│  ├─ settlement-service.yaml
│  ├─ configmap.yaml
│  └─ secret.yaml
└─ scripts/
   ├─ local-up.sh
   ├─ local-down.sh
   └─ test-scenarios.sh
```

이 구조의 핵심은 **코드와 문서, 실행과 배포 리소스가 분리되면서도 하나의 프로젝트 흐름으로 연결된다**는 점입니다.

### 7.2 루트 디렉토리

루트 디렉토리에는 프로젝트를 이해하고 실행하는 데 필요한 가장 중요한 진입점 파일을 둡니다.

#### `README.md`
프로젝트의 개요, 아키텍처, 기술 스택, 빠른 실행 가이드를 담는 메인 문서입니다.  
처음 보는 사람은 이 파일만 읽어도 PayFlow가 어떤 프로젝트인지 빠르게 이해할 수 있어야 합니다.

#### `docker-compose.yml`
로컬 개발 및 시연 환경에서 PostgreSQL, Redis, Kafka, 애플리케이션 컨테이너를 함께 실행하기 위한 구성 파일입니다. Docker Compose는 멀티 컨테이너 애플리케이션을 정의하고 실행하는 데 적합한 도구입니다. [Source](https://docs.docker.com/compose/)

### 7.3 서비스 디렉토리

PayFlow의 핵심 비즈니스 로직은 서비스 단위로 분리합니다.

#### `payment-service/`
결제 승인과 취소를 담당하는 핵심 서비스입니다.

주요 책임:
- 결제 승인 API
- 결제 취소 API
- `Idempotency-Key` 검증
- Redis 기반 중복 요청 방지
- 승인 완료 후 Kafka 이벤트 발행

이 서비스는 PayFlow의 진입점이자, 전체 흐름의 시작점입니다.

#### `ledger-service/`
원장 기록을 담당하는 서비스입니다.

주요 책임:
- 결제 승인/취소 결과에 대응하는 원장 기록 생성
- Kafka 이벤트 소비
- 회계 추적용 데이터 관리

이 서비스는 결제 이후 후속 처리 흐름을 분리하는 역할을 합니다.

#### `settlement-service/`
정산 흐름을 담당하는 서비스입니다.

주요 책임:
- 정산 대상 조회
- 정산 상태 전이 관리
- 정산 배치 실행
- Kafka 이벤트 또는 DB 기준 후속 정산 처리

이 서비스는 단순 API 프로젝트를 넘어서, 배치 및 운영 흐름까지 포함하는 구조를 보여줍니다.

### 7.4 문서 디렉토리

#### `docs/`
PayFlow의 설계 의도와 실행 방법을 문서화한 디렉토리입니다.

포트폴리오 프로젝트에서는 “코드가 있다”보다  
**“왜 그렇게 만들었는지 설명할 수 있다”**가 더 중요하기 때문에, `docs/` 디렉토리는 매우 중요한 역할을 합니다.

포함 문서:
- `architecture.md`
- `event-spec.md`
- `api-spec.md`
- `erd.md`
- `failure-scenarios.md`
- `local-run.md`

이 문서들은 각각 구조, 이벤트, API, 데이터 모델, 장애 대응, 실행 방법을 담당합니다.

### 7.5 배포 디렉토리

#### `k8s/`
Kubernetes 배포 리소스를 관리하는 디렉토리입니다.

이 디렉토리는 PayFlow를 단순 로컬 실행 프로젝트에서,  
**배포 가능한 프로젝트**로 확장하는 핵심 역할을 합니다.

포함 리소스 예시:
- `Deployment`
- `Service`
- `ConfigMap`
- `Secret`
- namespace 정의

Kubernetes는 서비스 디스커버리, 로드밸런싱, 롤아웃/롤백, self-healing, 확장성 같은 운영 기능을 제공하는 플랫폼입니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 7.6 스크립트 디렉토리

#### `scripts/`
로컬 실행, 종료, 테스트 시나리오 반복 수행을 돕는 보조 스크립트를 둡니다.

예시:
- `local-up.sh`
- `local-down.sh`
- `test-scenarios.sh`

이 디렉토리는 필수는 아니지만, 프로젝트의 실행성과 재현성을 높이는 데 도움이 됩니다.

### 7.7 CI 디렉토리

#### `.github/workflows/`
GitHub Actions 기반 CI 설정을 관리합니다.

주요 목적:
- 빌드 자동화
- 테스트 자동 실행
- 프로젝트의 기본 신뢰성 확보

이 디렉토리가 있으면 저장소가 단순한 코드 보관소가 아니라,  
**지속적으로 검증 가능한 프로젝트**라는 인상을 줄 수 있습니다.

### 7.8 구조 설계 의도

PayFlow의 디렉토리 구조는 다음 원칙에 따라 설계합니다.

#### 1) 서비스는 책임 기준으로 분리
결제, 원장, 정산을 각각 별도 서비스로 나눠 도메인 경계를 드러냅니다.

#### 2) 문서는 코드와 동등하게 중요
실제 포트폴리오에서는 코드만큼 문서가 중요하기 때문에 `docs/`를 별도 디렉토리로 관리합니다.

#### 3) 실행과 배포를 분리
로컬 실행은 `docker-compose.yml`, 배포 리소스는 `k8s/`로 분리해 각각의 목적을 명확히 합니다.

#### 4) 포트폴리오 리뷰 흐름을 고려
README → docs → local-run → 서비스 코드 → k8s 리소스 순으로 보여주면 프로젝트 설명이 가장 자연스럽습니다.

### 7.9 프로젝트 구조가 주는 어필 포인트

이 구조를 통해 PayFlow는 다음과 같은 인상을 줄 수 있습니다.

- 서비스 경계를 이해하고 있다
- 실행 환경 재현성을 고려했다
- 배포 리소스를 별도로 관리할 줄 안다
- 문서화 습관이 있다
- 면접에서 코드와 설계를 함께 설명할 수 있다

즉 PayFlow의 프로젝트 구조는 단순한 폴더 정리가 아니라,  
**백엔드 프로젝트를 어떻게 구성하고 전달할 것인가에 대한 설계 결과물**이라고 볼 수 있습니다.
