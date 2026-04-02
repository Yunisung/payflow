# docs/testing.md

## 1. 문서 목적

이 문서는 PayFlow의 테스트 전략과 CI/CD 파이프라인 구성을 정리하기 위한 문서입니다.  
PayFlow는 결제 승인, 결제 취소, 원장 기록, 정산 처리라는 핵심 도메인을 다루므로, 단순히 “코드가 실행된다”보다 **도메인 규칙이 안전하게 유지되는지**, **중복 요청이 방지되는지**, **이벤트 기반 후속 처리가 실제 환경과 비슷하게 검증되는지**, **배포 전후 품질 기준이 어떻게 유지되는지**를 설명하는 것이 더 중요합니다. Spring Boot는 테스트를 위한 유틸리티와 여러 테스트 모듈을 제공하고, 대부분의 프로젝트는 `spring-boot-starter-test`를 통해 JUnit Jupiter와 함께 테스트 기반을 구성합니다. [Source](https://docs.spring.io/spring-boot/reference/testing/index.html)

또한 PayFlow는 Redis, PostgreSQL, Kafka처럼 외부 의존성이 중요한 구조를 갖기 때문에, 통합 테스트에서는 실제 서비스에 가까운 환경이 필요합니다. Testcontainers는 PostgreSQL이나 Kafka 같은 의존 서비스를 Docker 컨테이너로 띄워 통합 테스트에 사용할 수 있게 해주며, 로컬과 CI 환경에서 보다 현실적인 테스트를 가능하게 합니다. [Source](https://testcontainers.com/guides/testcontainers-container-lifecycle/)

---

## 2. 테스트 설계 방향

PayFlow의 테스트 전략은 지금까지 문서에서 유지해온 구조와 동일합니다.  
즉, `payment-service`는 동기 API 처리와 멱등성을 중심으로 검증하고, `ledger-service`와 `settlement-service`는 Kafka 이벤트 소비 이후의 후속 처리와 상태 전이를 검증합니다. PostgreSQL은 최종 정합성을 보장하는 저장소이므로 DB 제약과 저장 결과를 반드시 확인해야 하고, Redis는 `Idempotency-Key` 기반 보호 장치이므로 중복 요청 시나리오를 반드시 테스트해야 합니다. Kafka는 producer와 consumer를 분리하고, 이벤트를 내구성 있게 저장하며, 재처리 가능한 구조를 제공하므로, 후속 처리 테스트에서도 핵심 역할을 가집니다. [Source](https://kafka.apache.org/intro)

PayFlow의 테스트는 크게 세 층으로 나뉩니다.

- 단위 테스트: 도메인 규칙과 순수 로직 검증
- 통합 테스트: 애플리케이션과 외부 의존성 연결 검증
- E2E 테스트: 실제 사용자 시나리오 단위 흐름 검증

이 구조는 “빠르게 실패를 잡는 테스트”와 “실제 환경에 가까운 테스트”를 분리해 유지 비용과 신뢰도를 균형 있게 가져가려는 목적을 가집니다.

---

## 3. 테스트 피라미드

PayFlow의 테스트는 많이 돌리는 테스트와 무겁지만 신뢰도 높은 테스트를 구분해 운영합니다.  
JUnit Jupiter는 Java 테스트 작성의 기본 프로그래밍 모델을 제공하고, Spring Boot는 애플리케이션 유형에 맞는 다양한 테스트 지원을 제공합니다. [Source](https://docs.junit.org/current/user-guide/) [Source](https://docs.spring.io/spring-boot/reference/testing/index.html)

```mermaid
flowchart TD
    A[E2E Tests\n전체 승인-이벤트-정산 흐름 검증] --> B[Integration Tests\nDB/Redis/Kafka 포함]
    B --> C[Unit Tests\n도메인 규칙/상태 전이/검증 로직]
```

PayFlow는 이 피라미드에서 **단위 테스트를 가장 많이**, **통합 테스트를 그다음**, **E2E 테스트는 핵심 시나리오만 제한적으로** 가져가는 구성을 권장합니다.  
이렇게 해야 PR 단위 품질 확인 속도를 유지하면서도, 멱등성·이벤트 처리·정산 상태 전이처럼 실제 장애로 이어질 수 있는 흐름을 놓치지 않을 수 있습니다.

---

## 4. 테스트 범위 요약

| 테스트 종류 | 목적 | 주요 대상 | 실행 빈도 |
|---|---|---|---|
| 단위 테스트 | 도메인 규칙과 순수 로직 검증 | 상태 전이, 계산, 검증기, 매퍼 | 매 커밋 / PR |
| 통합 테스트 | 애플리케이션 + 외부 의존성 연결 검증 | PostgreSQL, Redis, Kafka 연동 | PR / main merge |
| E2E 테스트 | 사용자 시나리오 전체 흐름 검증 | 승인 → 이벤트 → 원장 → 정산 | main / 배포 전 |
| 배포 검증 테스트 | 새 버전 정상 동작 확인 | 헬스체크, smoke test, rollout | 배포 직후 |

이 표는 테스트를 기술별로 나누는 것이 아니라, **어떤 위험을 어느 레벨에서 잡을 것인가**로 나누기 위한 기준입니다.

---

## 5. 단위 테스트 전략

단위 테스트는 PayFlow 테스트 전략의 가장 아래층이자 가장 중요한 기반입니다.  
이 레벨에서는 Spring 컨테이너, 데이터베이스, Redis, Kafka 없이도 검증 가능한 로직을 최대한 분리해서 테스트합니다. JUnit Jupiter는 테스트 메서드 기반의 프로그래밍 모델과 확장 모델을 제공하며, Spring Boot는 일반적으로 `spring-boot-starter-test`를 통해 JUnit Jupiter와 함께 테스트 기반을 구성하도록 돕습니다. [Source](https://docs.junit.org/current/user-guide/) [Source](https://docs.spring.io/spring-boot/reference/testing/index.html)

### 단위 테스트 대상 예시

- 결제 상태 전이 규칙
- 취소 가능 여부 판단 로직
- 정산 상태 전이 규칙
- 금액 계산기
- 요청 검증기
- 에러 코드 매핑
- 이벤트 payload 조립 로직
- 멱등 요청 비교용 request hash 생성기

### 예시 시나리오

- `APPROVED` 상태 결제만 취소 가능해야 한다
- `CANCELLED` 상태 결제는 다시 취소할 수 없어야 한다
- 정산 상태는 `READY -> PROCESSING -> COMPLETED/FAILED`만 허용해야 한다
- 동일 요청 본문은 동일 request hash를 생성해야 한다
- 잘못된 amount는 검증 단계에서 차단되어야 한다

단위 테스트는 빠르게 실행되고 실패 원인을 바로 알 수 있어야 하므로, 외부 의존성 없이 순수 객체 중심으로 작성하는 것이 좋습니다.

---

## 6. Spring Boot 테스트 계층 전략

PayFlow는 Spring Boot 기반 서비스이므로, 테스트도 애플리케이션 전체를 매번 띄우기보다 **테스트 목적에 따라 범위를 나눠서** 가져가는 것이 효율적입니다. Spring Boot는 다양한 테스트 유틸리티와 자동 설정 지원을 제공하며, 일반적인 전체 애플리케이션 테스트와 특정 영역 중심 테스트를 모두 지원합니다. [Source](https://docs.spring.io/spring-boot/reference/testing/index.html)

### 권장 구분

- 순수 로직: JUnit + Mockito 중심
- 웹 계층: 컨트롤러 요청/응답 검증
- 영속 계층: Repository 및 DB 매핑 검증
- 전체 애플리케이션: `@SpringBootTest` 기반 통합 검증

이 구분은 모든 테스트를 무겁게 만드는 것을 피하고, 실패 원인을 더 빨리 좁히기 위한 전략입니다.

---

## 7. `payment-service` 테스트 전략

`payment-service`는 PayFlow의 핵심 진입점이므로 가장 촘촘하게 테스트해야 합니다.  
이 서비스는 결제 승인, 취소, 멱등성, PostgreSQL 저장, Kafka 이벤트 발행까지 여러 책임이 모여 있으므로, 테스트도 이를 레이어별로 분해해 다룹니다.

### 단위 테스트 포인트
- 승인 요청 검증
- 취소 가능 상태 판단
- 에러 코드 변환
- 응답 DTO 매핑
- 동일 요청 비교 로직

### 통합 테스트 포인트
- 승인 API 호출 시 `payments` 저장 여부
- 동일 `Idempotency-Key` 재호출 시 중복 생성 방지
- 동일 키 + 다른 요청 본문 충돌 처리
- 승인 성공 후 `payments.approved` 발행 여부
- 취소 성공 후 `payment_cancellations` 저장 및 상태 변경 여부

### E2E 테스트 포인트
- 승인 → 조회 → 취소까지의 전체 사용자 흐름
- 승인 후 후속 서비스 반영까지의 종단 흐름

PayFlow의 멱등성은 특히 중요한 품질 축이므로, 승인 성공 테스트보다 **“같은 요청을 다시 보내도 안전한가”**를 더 강조하는 편이 문서 흐름과 맞습니다. Stripe도 생성/수정 요청에서 idempotency key를 사용해 같은 작업이 두 번 수행되지 않도록 하는 방식을 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 8. `ledger-service` 테스트 전략

`ledger-service`는 Kafka consumer 성격이 강하므로, 단순 REST API 테스트보다 **이벤트 소비 후 DB 반영**을 중점적으로 테스트합니다. Kafka는 producer와 consumer를 분리하고, 같은 key를 가진 이벤트를 같은 partition에 기록해 순서를 유지할 수 있으며, 이벤트를 내구성 있게 저장해 재처리를 가능하게 합니다. [Source](https://kafka.apache.org/intro)

### 단위 테스트 포인트
- 이벤트 payload 파싱
- 승인/취소 이벤트에 따른 원장 방향 결정
- 중복 이벤트 감지 조건
- 실패 시 재처리 가능 상태 판정

### 통합 테스트 포인트
- `payments.approved` 소비 후 `ledger_entries` 생성
- `payments.cancelled` 소비 후 반대 원장 생성
- 같은 이벤트 재소비 시 중복 기록 방지
- 존재하지 않는 결제 참조 시 예외 처리

이 서비스는 “API가 성공했는가”보다 “이벤트를 정확히 해석하고 DB에 안전하게 반영했는가”가 더 중요합니다.

---

## 9. `settlement-service` 테스트 전략

`settlement-service`는 상태 전이 테스트가 핵심입니다.  
이 서비스는 승인 이벤트 기반 정산 대상 생성과, 실행 API 또는 배치 기반 상태 전이를 함께 가지므로, CRUD보다 상태 기반 검증이 더 중요합니다.

### 단위 테스트 포인트
- 정산 상태 전이 규칙
- 실행 가능 대상 필터링
- 부분 실패 시 상태 계산
- 실패 건 재처리 대상 판단

### 통합 테스트 포인트
- 승인 이벤트 소비 후 `settlements` 생성
- `POST /api/v1/settlements/run` 호출 시 상태 전이
- 일부 실패 발생 시 `FAILED`만 남고 나머지는 `COMPLETED` 처리
- 같은 승인 이벤트 재소비 시 중복 정산 생성 방지

정산 테스트는 특히 `failure-scenarios.md`와 연결되므로, “실패한 일부 항목만 다시 처리할 수 있는가”를 문서상 강조하는 것이 좋습니다.

---

## 10. 통합 테스트 전략

통합 테스트는 PayFlow의 실제 의존성을 검증하는 핵심 구간입니다.  
이 레벨에서는 애플리케이션과 PostgreSQL, Redis, Kafka의 연결이 올바르게 동작하는지 확인해야 합니다. Testcontainers는 PostgreSQL이나 Kafka 같은 서비스를 Docker 컨테이너로 띄워 테스트에 사용할 수 있게 해주며, 여러 테스트 클래스에서 공통 컨테이너를 재사용하는 패턴도 설명합니다. 이는 로컬과 CI 환경에서 보다 현실적인 통합 테스트를 구성하는 데 매우 유용합니다. [Source](https://testcontainers.com/guides/testcontainers-container-lifecycle/)

### 통합 테스트가 꼭 필요한 이유

- 멱등성은 메모리 mock만으로는 충분히 검증되지 않음
- PostgreSQL 제약 조건은 실제 DB에서 검증해야 의미가 있음
- Kafka 이벤트 발행/소비는 실제 브로커가 있는 환경에서 검증해야 신뢰도가 높음
- 서비스 간 책임 분리가 실제 연결에서 유지되는지 확인해야 함

### 통합 테스트 대상 예시

- 승인 API + PostgreSQL 저장
- 승인 API + Redis 멱등키 저장
- 승인 API + Kafka 이벤트 발행
- 승인 이벤트 + `ledger_entries` 생성
- 승인 이벤트 + `settlements` 생성
- 취소 이벤트 + 상태 보정 반영

---

## 11. Testcontainers 사용 전략

PayFlow는 통합 테스트에서 가능한 한 실제 환경과 비슷한 구성을 재현하는 것을 목표로 하므로, Testcontainers를 사용하는 전략이 자연스럽습니다. Testcontainers는 통합 테스트를 위해 필요한 서비스를 Docker 컨테이너로 실행할 수 있게 해주며, 공통 base class에서 컨테이너를 한 번만 띄워 여러 테스트가 공유하는 패턴도 사용할 수 있습니다. [Source](https://testcontainers.com/guides/testcontainers-container-lifecycle/)

### 권장 대상
- PostgreSQL
- Kafka
- 필요 시 Redis

### 권장 원칙
- 테스트 클래스마다 컨테이너를 무조건 새로 띄우기보다, 공통 기반 클래스로 공유 여부를 검토
- 테스트 격리를 위해 데이터 초기화 전략 명확화
- CI 환경에서도 동일 방식으로 실행되도록 구성
- 로컬 Docker 환경과 CI runner 환경의 차이를 최소화

이 전략의 장점은 “테스트에서는 H2를 쓰고 실제는 PostgreSQL을 쓴다”처럼 환경 차이에서 생기는 문제를 줄일 수 있다는 점입니다.

---

## 12. E2E 테스트 전략

E2E 테스트는 가장 적은 수로 운영하되, 가장 중요한 사용자 시나리오를 검증하는 데 집중합니다.  
PayFlow는 결제 도메인이므로, 단순 성공 API 호출보다 **승인 → 중복 재요청 → 이벤트 후속 처리 → 정산까지 이어지는 흐름**을 종단 기준으로 보는 것이 중요합니다.

### 핵심 E2E 시나리오

#### 시나리오 1: 정상 승인 흐름
1. 승인 요청
2. `payments` 저장 확인
3. `payments.approved` 발행 확인
4. `ledger_entries` 생성 확인
5. `settlements` 생성 확인

#### 시나리오 2: 멱등 재요청
1. 동일 `Idempotency-Key`로 승인 요청
2. 같은 요청 재호출
3. 동일 결과 반환 확인
4. 추가 결제 레코드가 생기지 않음 확인

#### 시나리오 3: 동일 키 + 다른 본문 충돌
1. 승인 요청 1회 성공
2. 같은 키로 amount를 바꿔 재요청
3. `409 Conflict` 확인

#### 시나리오 4: 승인 후 취소
1. 승인 요청
2. 취소 요청
3. `payment_cancellations` 생성 확인
4. 취소 이벤트 후 원장/정산 보정 확인

이 시나리오들은 API 문서, 이벤트 문서, ERD 문서, 장애 문서의 흐름을 가장 직접적으로 연결합니다.

---

## 13. 장애 중심 테스트 전략

PayFlow의 테스트는 정상 시나리오만 검증하면 충분하지 않습니다.  
`failure-scenarios.md`에서 다뤘듯이, 결제 시스템은 실패 상황에서 더 많은 품질 차이가 드러납니다. 따라서 테스트 문서에서도 다음 케이스를 별도로 강조해야 합니다.

### 반드시 검증할 실패 케이스
- 잘못된 승인 요청 → `400`
- 동일 멱등키 동일 요청 → 기존 결과 재사용
- 동일 멱등키 다른 요청 → `409`
- 이미 취소된 결제 재취소 → `409` 또는 `422`
- DB unique constraint 충돌 시 의미 있는 오류 반환
- Kafka 이벤트 중복 소비 시 중복 반영 방지
- 정산 일부 실패 시 부분 성공 + 실패 건 유지

특히 멱등성은 단순 로직 테스트보다 시스템 전체 안정성과 직접 연결되므로, API / Redis / DB / 이벤트 흐름을 함께 검증하는 쪽이 문서 톤과 맞습니다. Stripe는 동일 idempotency key 재사용 시 최초 결과를 재사용하고, 다른 파라미터가 들어오면 오류로 처리하는 원칙을 설명합니다. [Source](https://docs.stripe.com/api/idempotent_requests)

---

## 14. 테스트 데이터 전략

PayFlow의 테스트 데이터는 실제 비즈니스 흐름을 읽기 쉽게 만드는 것이 중요합니다.  
즉, 임의의 숫자보다 의미 있는 식별자를 사용해 승인·취소·정산 관계를 바로 이해할 수 있게 만드는 편이 좋습니다.

### 권장 명명 규칙 예시
- `ORD-20260402-0001`
- `USER-1001`
- `pay_001`
- `can_001`
- `set_001`
- `pay-approve-001`

### 원칙
- 한 테스트가 다른 테스트 데이터에 의존하지 않도록 구성
- 고정 fixture와 동적 fixture를 구분
- 이벤트 payload 예시는 `event-spec.md`와 동일한 네이밍 사용
- 상태값은 문서 전체와 동일하게 `APPROVED`, `CANCELLED`, `READY`, `COMPLETED` 등을 사용

이렇게 해야 문서와 테스트 코드의 용어가 따로 놀지 않습니다.

---

## 15. 로컬 테스트 실행 전략

PayFlow는 local-run 문서와 연결되므로, 테스트도 로컬에서 바로 돌릴 수 있는 구조여야 합니다.  
즉, 개발자는 빠른 피드백이 필요한 단위 테스트와, 외부 의존성이 포함된 통합 테스트를 구분해서 실행할 수 있어야 합니다.

### 권장 실행 방식

#### 단위 테스트
```bash
./gradlew test
```

#### 통합 테스트
```bash
./gradlew integrationTest
```

#### 전체 테스트
```bash
./gradlew check
```

#### 특정 서비스만 테스트
```bash
./gradlew :payment-service:test
./gradlew :ledger-service:test
./gradlew :settlement-service:test
```

실제 태스크 이름은 프로젝트 구성에 따라 다를 수 있지만, 중요한 것은 **빠른 테스트와 무거운 테스트를 분리**하는 것입니다.

---

## 16. CI/CD 설계 방향

PayFlow의 CI/CD는 “코드 푸시 → 자동 빌드 → 자동 테스트 → 이미지 생성 → 배포 검증” 흐름을 명확하게 보여주는 데 목적이 있습니다. GitHub Actions는 CI/CD 플랫폼으로서 build, test, deploy 파이프라인을 자동화할 수 있고, workflow, jobs, steps, runner, matrix 같은 개념으로 파이프라인을 구성합니다. 워크플로는 YAML로 저장되며, pull request나 push 같은 이벤트를 기준으로 실행될 수 있습니다. [Source](https://docs.github.com/en/actions/about-github-actions/understanding-github-actions)

PayFlow의 파이프라인은 크게 두 단계로 나눕니다.

- CI: 코드 품질과 테스트 검증
- CD: 이미지 배포와 rollout 검증

이렇게 나누면 PR 단계에서는 빠른 품질 피드백을 주고, main 브랜치 이후에는 배포 자동화와 안정성 검증으로 이어갈 수 있습니다.

---

## 17. CI 파이프라인 구성

CI는 Pull Request 단계에서 가장 먼저 동작하는 방어선입니다.  
GitHub Actions의 workflow는 특정 이벤트에 의해 시작되고, 하나 이상의 job으로 구성되며, 각 job은 같은 runner 위에서 순차 step으로 실행됩니다. job 간 의존성을 두면 순차 실행도 가능하고, 독립 job은 병렬 실행도 가능합니다. [Source](https://docs.github.com/en/actions/about-github-actions/understanding-github-actions)

### 권장 CI 단계

1. 코드 체크아웃
2. Java 21 설정
3. Gradle 캐시 복원
4. 컴파일
5. 단위 테스트
6. 통합 테스트
7. 테스트 리포트 업로드
8. 필요 시 Docker image build 검증

### 권장 분리 방식

- `lint-and-unit-test`
- `integration-test`
- `build-artifact`

이렇게 나누면 빠른 실패를 앞쪽에서 잡고, 통합 테스트는 뒤쪽에서 실행할 수 있습니다.

---

## 18. CD 파이프라인 구성

CD는 main 브랜치 머지 이후 또는 수동 실행 기준으로 동작하게 두는 것이 가장 안정적입니다.  
PayFlow는 Kubernetes Deployment 기반 구조를 사용하므로, CD의 목적은 단순 이미지 업로드가 아니라 **새 버전 배포 → rollout 상태 확인 → 실패 시 rollback 가능 상태 확보**까지 포함하는 것입니다. Kubernetes Deployment는 declarative update를 수행하고, rollout status를 통해 진행 상태를 확인할 수 있으며, revision history를 유지해 rollback이 가능합니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

### 권장 CD 단계

1. Docker image build
2. registry push
3. Kubernetes manifest 또는 image tag 갱신
4. `kubectl apply`
5. `kubectl rollout status`
6. smoke test
7. 실패 시 rollback 또는 수동 개입

이 흐름은 `docs/deployment.md`와 직접 연결됩니다.

---

## 19. GitHub Actions 워크플로 전략

GitHub Actions는 workflow, jobs, steps, runners, matrix를 기반으로 파이프라인을 구성합니다. 하나의 workflow는 여러 job을 포함할 수 있고, job은 병렬 또는 순차로 실행할 수 있으며, matrix를 사용하면 다양한 Java 버전이나 환경 조합으로 같은 테스트를 반복 실행할 수 있습니다. [Source](https://docs.github.com/en/actions/about-github-actions/understanding-github-actions)

PayFlow에서는 다음과 같이 나누는 구성이 가장 설명하기 좋습니다.

### `.github/workflows/ci.yml`
- PR / push 시 실행
- 빌드
- 단위 테스트
- 통합 테스트
- 리포트 업로드

### `.github/workflows/cd.yml`
- main merge 또는 manual dispatch 시 실행
- 이미지 빌드 / 푸시
- Kubernetes 배포
- rollout 확인
- smoke test

### `.github/workflows/nightly-e2e.yml`
- 스케줄 실행
- 핵심 E2E 흐름 점검
- 테스트 리포트 보관

이렇게 나누면 “빠른 피드백용 파이프라인”과 “배포 파이프라인”이 섞이지 않아 이해하기 쉽습니다.

---

## 20. 권장 CI 워크플로 예시

```yaml
name: CI

on:
  pull_request:
  push:
    branches:
      - main
      - develop

jobs:
  unit-test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-java@v4
        with:
          distribution: temurin
          java-version: '21'
      - name: Grant execute permission
        run: chmod +x gradlew
      - name: Unit tests
        run: ./gradlew test

  integration-test:
    runs-on: ubuntu-latest
    needs: unit-test
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-java@v4
        with:
          distribution: temurin
          java-version: '21'
      - name: Grant execute permission
        run: chmod +x gradlew
      - name: Integration tests
        run: ./gradlew integrationTest

  build:
    runs-on: ubuntu-latest
    needs: integration-test
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-java@v4
        with:
          distribution: temurin
          java-version: '21'
      - name: Grant execute permission
        run: chmod +x gradlew
      - name: Build
        run: ./gradlew build
```

이 예시는 GitHub Actions의 workflow → jobs → steps 구조를 가장 단순하게 보여줍니다. GitHub Actions는 repository 이벤트를 기준으로 workflow를 실행하고, 각 job은 runner 위에서 step 단위로 실행됩니다. [Source](https://docs.github.com/en/actions/about-github-actions/understanding-github-actions)

---

## 21. 권장 CD 워크플로 예시

```yaml
name: CD

on:
  workflow_dispatch:
  push:
    branches:
      - main

jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Build image
        run: echo "build docker images"

      - name: Push image
        run: echo "push docker images to registry"

      - name: Deploy to Kubernetes
        run: |
          kubectl apply -f k8s/
          kubectl rollout status deployment/payment-service -n payflow
          kubectl rollout status deployment/ledger-service -n payflow
          kubectl rollout status deployment/settlement-service -n payflow

      - name: Smoke test
        run: |
          curl -f http://example-payflow/actuator/health
```

Kubernetes Deployment는 rollout 진행 상태를 확인할 수 있고, revision history를 유지해 rollback 가능한 구조를 제공합니다. 따라서 CD에서는 단순 apply보다 `rollout status` 확인까지 포함하는 편이 훨씬 설득력 있습니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

---

## 22. 배포 후 검증 전략

PayFlow는 배포 문서와 동일하게, 배포가 끝났다고 바로 성공으로 보지 않습니다.  
새 버전이 실제로 준비되었는지, 헬스체크가 통과하는지, 주요 API가 동작하는지, 메트릭이 수집되는지를 최소한 확인해야 합니다. Kubernetes는 rollout 상태와 revision history를 추적하고, readiness/liveness/startup probe를 통해 Pod의 건강 상태를 제어합니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/) [Source](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/)

### 권장 배포 후 검증 항목
- `kubectl rollout status` 성공 여부
- `/actuator/health` 응답 확인
- 승인 API smoke test
- Prometheus scrape target 정상 여부
- Grafana 대시보드에 새 버전 메트릭 유입 확인

이 검증은 테스트 문서와 deployment 문서를 연결하는 중요한 구간입니다.

---

## 23. 롤백 전략

새 배포가 실패하면 CI/CD 파이프라인도 빠르게 원복할 수 있어야 합니다.  
Kubernetes Deployment는 rollout history와 revision을 유지하므로, 문제가 있는 배포를 이전 revision으로 되돌릴 수 있습니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

### 운영 절차 예시

```bash
kubectl rollout history deployment/payment-service -n payflow
kubectl rollout undo deployment/payment-service -n payflow
```

PayFlow에서는 특히 `payment-service`가 외부 요청 진입점이므로, 새 버전에서 readiness 실패나 5xx 증가가 보이면 가장 먼저 rollback을 고려하는 전략이 자연스럽습니다.

---

## 24. 테스트 리포트와 품질 게이트

PayFlow의 CI는 단순 성공/실패만 보여주기보다, 어떤 레벨의 테스트가 통과했는지 구분해 보여주는 것이 좋습니다.  
포트폴리오에서는 특히 아래 항목이 중요합니다.

### 권장 리포트 항목
- 단위 테스트 통과 수
- 통합 테스트 통과 수
- E2E 테스트 통과 수
- 실패 테스트 목록
- 서비스별 테스트 분포

### 권장 품질 게이트
- 단위 테스트 실패 시 merge 차단
- 통합 테스트 실패 시 image build 중단
- smoke test 실패 시 배포 성공 처리 금지
- 배포 후 rollout 실패 시 manual approval 또는 rollback 전환

이 구조는 “CI/CD를 붙였다”를 넘어서 “어디서 배포를 멈출지 알고 있다”는 운영 감각을 보여줍니다.

---

## 25. 모니터링과 테스트의 연결

PayFlow의 테스트와 모니터링은 따로 떨어진 주제가 아닙니다.  
테스트는 배포 전 품질을 확인하는 단계이고, Prometheus와 Grafana는 배포 후 실제 동작을 관찰하는 단계입니다. Prometheus는 메트릭을 시계열 데이터로 저장하고, Grafana는 이를 그래프와 대시보드로 시각화합니다. [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)

즉, 테스트 문서에서는 다음 연결을 분명히 남기는 것이 좋습니다.

- 테스트는 “예상 동작”을 검증한다
- 모니터링은 “실제 운영 동작”을 관찰한다
- 두 문서는 서로 대체 관계가 아니라 연결 관계다

예를 들어 승인 API E2E 테스트가 통과했더라도, 실제 배포 후 5xx 비율이 증가하면 모니터링이 이를 잡아야 합니다. 반대로 모니터링에서 이벤트 소비 지연이 반복되면, 통합 테스트 시나리오를 보강하는 근거가 될 수 있습니다.

---

## 26. 문서 간 연결

이 문서는 다른 문서와 다음처럼 연결됩니다.

- `README.md`: 프로젝트 전체 품질 전략과 운영 시야 요약
- `docs/architecture.md`: 어떤 서비스 책임을 어떤 테스트 레벨로 검증할지 설명
- `docs/event-spec.md`: Kafka 이벤트 발행/소비 테스트 기준
- `docs/api-spec.md`: 승인/취소/정산 API 요청·응답 검증 기준
- `docs/erd.md`: DB 저장 결과와 제약 조건 검증 기준
- `docs/failure-scenarios.md`: 실패 시나리오 테스트 기준
- `docs/local-run.md`: 로컬 테스트 실행 방법
- `docs/deployment.md`: 배포 후 smoke test, rollout 확인, rollback 전략
- `docs/testing.md`: 테스트 전략과 CI/CD

즉, README가 프로젝트의 큰 그림을 보여주고, architecture 문서가 구조를 설명한다면, 이 문서는 그 구조를 어떻게 검증하고 자동화된 파이프라인으로 보호할 것인지를 설명하는 역할을 합니다.

---

## 27. 한 문장 요약

PayFlow의 테스트 문서는 JUnit과 Spring Boot 기반 단위 테스트로 도메인 규칙을 검증하고, Testcontainers 기반 통합 테스트로 PostgreSQL·Redis·Kafka 연동을 현실적으로 검증하며, 핵심 승인·취소·정산 흐름은 E2E 테스트로 확인하고, GitHub Actions 기반 CI/CD 파이프라인으로 빌드·테스트·배포·rollout·rollback까지 자동화하는 전략을 정리한 문서입니다. [Source](https://docs.junit.org/current/user-guide/) [Source](https://docs.spring.io/spring-boot/reference/testing/index.html) [Source](https://testcontainers.com/guides/testcontainers-container-lifecycle/) [Source](https://docs.github.com/en/actions/about-github-actions/understanding-github-actions) [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)
