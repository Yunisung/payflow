# docs/deployment.md

## 1. 문서 목적

이 문서는 PayFlow를 Kubernetes 환경에 배포하는 전략과, 배포 이후 상태를 관찰하기 위한 모니터링 구성을 정리한 문서입니다.  
PayFlow는 로컬 개발 단계에서는 Docker Compose로 PostgreSQL, Redis, Kafka, 애플리케이션을 재현 가능하게 실행하고, 운영 관점에서는 Kubernetes를 통해 배포 안정성, 설정 분리, 자동 복구, 확장성을 설명하는 구조를 갖습니다. Kubernetes는 서비스 디스커버리, 로드밸런싱, 자동 롤아웃/롤백, self-healing, Secret/ConfigMap 기반 설정 분리를 제공하므로, PayFlow 같은 다중 서비스 백엔드 포트폴리오를 운영 가능한 형태로 설명하기에 적합합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

또한 Kubernetes는 모니터링 도구를 강제하지 않기 때문에, PayFlow는 메트릭 수집에는 Prometheus, 시각화에는 Grafana를 사용하는 구성을 채택합니다. Prometheus는 HTTP pull 방식으로 시계열 메트릭을 수집·저장하고, Grafana는 이를 대시보드와 시각화로 전환하는 데 강점을 가집니다. [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)

---

## 2. 배포 설계 방향

PayFlow의 배포 전략은 지금까지 문서에서 유지해온 흐름과 동일합니다.  
즉, 핵심 도메인인 결제 승인·취소·원장·정산은 각 서비스의 책임으로 나누고, PostgreSQL은 최종 상태 저장소, Redis는 멱등성 보호 계층, Kafka는 후속 처리 이벤트 계층으로 구분합니다. Kubernetes 배포 문서도 이 역할 분리를 유지하면서, “서비스를 어떻게 띄우는가”보다 “어떻게 안전하게 교체하고, 어떻게 건강 상태를 확인하며, 어떻게 장애를 줄이는가”에 초점을 맞춥니다. Kubernetes의 Deployment는 Pod와 ReplicaSet에 대한 declarative update를 제공하고, RollingUpdate를 통해 구버전 Pod를 점진적으로 줄이고 신버전 Pod를 늘리는 방식으로 배포를 진행할 수 있습니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

즉, 이 문서의 핵심은 단순 배포 명령이 아니라 다음 네 가지입니다.

- 어떤 리소스로 애플리케이션과 설정을 분리할 것인가
- 어떤 방식으로 무중단에 가까운 롤링 배포를 할 것인가
- 어떤 probe로 서비스 건강 상태를 판단할 것인가
- 어떤 메트릭과 대시보드로 운영 상태를 관찰할 것인가

---

## 3. 배포 대상과 범위

PayFlow의 Kubernetes 배포 대상은 크게 두 층으로 나눌 수 있습니다.

첫째, 애플리케이션 계층입니다.

- `payment-service`
- `ledger-service`
- `settlement-service`

둘째, 인프라 계층입니다.

- PostgreSQL
- Redis
- Kafka

포트폴리오 기준으로는 애플리케이션 서비스 3개를 직접 Kubernetes에 배포하는 것이 핵심이며, PostgreSQL·Redis·Kafka는 로컬 데모에서는 별도 구성으로 둘 수 있고, 확장 데모에서는 Kubernetes 내부 또는 외부 관리형 리소스로 연결할 수 있습니다. Kubernetes는 애플리케이션 자체뿐 아니라 다양한 워크로드를 수용할 수 있지만, 데이터베이스나 메시지 브로커 같은 애플리케이션 레벨 서비스 자체를 기본 내장하지는 않습니다. 즉, 해당 컴포넌트들은 Kubernetes 위에서 운영하거나 외부 서비스로 연결해야 합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

---

## 4. 배포 아키텍처 개요

```mermaid
flowchart LR
    Client[Client / External Access]

    subgraph K8S[Kubernetes Cluster]
        Ingress[Ingress]
        PS[payment-service Deployment / Service]
        LS[ledger-service Deployment / Service]
        SS[settlement-service Deployment / Service]
        CM[ConfigMap]
        SEC[Secret]
        PROM[Prometheus]
        GRAF[Grafana]
    end

    subgraph External[External or Managed Infra]
        PG[(PostgreSQL)]
        RD[(Redis)]
        KF[(Kafka)]
    end

    Client --> Ingress
    Ingress --> PS
    PS --> PG
    PS --> RD
    PS --> KF

    KF --> LS
    KF --> SS
    LS --> PG
    SS --> PG

    PROM --> PS
    PROM --> LS
    PROM --> SS
    GRAF --> PROM

    CM --> PS
    CM --> LS
    CM --> SS
    SEC --> PS
    SEC --> LS
    SEC --> SS
```

이 구조는 architecture 문서에서 설명한 서비스 책임 분리를 유지하면서, Kubernetes가 제공하는 운영 계층을 추가한 형태입니다. Ingress와 Service는 네트워크 접근과 서비스 디스커버리를 담당하고, Deployment는 애플리케이션 Pod의 선언적 배포와 업데이트를 담당합니다. ConfigMap과 Secret은 설정과 민감 정보를 분리하고, Prometheus와 Grafana는 서비스 상태를 수집하고 시각화합니다. Kubernetes는 서비스 디스커버리, 로드밸런싱, 설정 관리, self-healing, rollout/rollback을 제공하는 빌딩 블록으로 동작합니다. [Source](https://kubernetes.io/docs/concepts/overview/) [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

---

## 5. Kubernetes 리소스 구성

PayFlow는 과도하게 복잡한 플랫폼 구조보다, 포트폴리오에서 설명 가능한 수준의 핵심 리소스만 명확하게 구성합니다.

| 리소스 | 역할 | 적용 대상 |
|---|---|---|
| `Namespace` | 프로젝트 격리 | `payflow` |
| `Deployment` | 애플리케이션 배포와 롤링 업데이트 | 각 서비스 |
| `Service` | 내부/외부 네트워크 노출 | 각 서비스 |
| `ConfigMap` | 비민감 설정 분리 | 공통 설정 |
| `Secret` | DB 비밀번호, 토큰 등 민감 정보 | 서비스별 |
| `Ingress` | 외부 HTTP 진입점 | `payment-service` 중심 |
| `HorizontalPodAutoscaler` | 필요 시 수평 확장 | 선택 적용 |
| `PersistentVolumeClaim` | 상태 저장 리소스 연결 시 사용 | DB 등 선택 적용 |

Kubernetes의 설계 철학은 monolithic PaaS가 아니라 조합 가능한 빌딩 블록을 제공하는 데 있으므로, PayFlow도 이 원칙에 맞춰 필요한 리소스를 명확히 나눠 사용합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

---

## 6. 서비스별 배포 전략

## 6.1 `payment-service`

`payment-service`는 외부 요청을 직접 받는 진입점이므로 가장 보수적으로 배포합니다.  
이 서비스는 결제 승인과 취소를 처리하고, Redis 기반 멱등성 확인, PostgreSQL 상태 저장, Kafka 이벤트 발행을 수행합니다. 따라서 rollout 시 새 버전이 Ready 되기 전에는 트래픽을 받지 않도록 readiness probe를 두고, replica를 최소 2개 이상 두는 구성이 가장 설명력이 좋습니다. Kubernetes는 준비되지 않은 Pod를 Service 백엔드로 광고하지 않도록 할 수 있으며, RollingUpdate로 트래픽 중단을 줄일 수 있습니다. [Source](https://kubernetes.io/docs/concepts/overview/) [Source](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/)

## 6.2 `ledger-service`

`ledger-service`는 Kafka consumer 성격이 강하므로 외부 트래픽보다는 안정적인 소비 지속성이 중요합니다.  
이 서비스는 `payments.approved`, `payments.cancelled` 같은 이벤트를 소비해 원장 기록을 생성하므로, readiness는 Kafka와 DB 연결 가능 여부를 기준으로 판단하고, liveness는 deadlock이나 소비 루프 이상 여부를 반영하는 편이 자연스럽습니다. Kubernetes의 liveness probe는 애플리케이션이 살아 있지만 더 이상 진행하지 못하는 상태를 감지해 컨테이너 재시작을 유도하는 데 적합합니다. [Source](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/)

## 6.3 `settlement-service`

`settlement-service`는 조회 API와 정산 상태 전이 로직을 함께 가지므로, API 응답 가능성과 배치/후속 처리 안정성을 함께 고려해야 합니다.  
정산 서비스는 approval 이벤트 소비, 정산 대상 생성, 실행 API 또는 스케줄 작업을 포함할 수 있으므로, rollout 시 processing 상태 데이터와 무관하게 새 버전이 정상 초기화되었는지 probe 기반으로 판단하는 것이 중요합니다. Kubernetes는 desired state를 기준으로 점진적으로 실제 상태를 변경하는 방식으로 rollout을 수행합니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

---

## 7. 권장 디렉터리 구조

```text
k8s/
├── namespace.yaml
├── configmap.yaml
├── secret.yaml
├── payment-service/
│   ├── deployment.yaml
│   └── service.yaml
├── ledger-service/
│   ├── deployment.yaml
│   └── service.yaml
├── settlement-service/
│   ├── deployment.yaml
│   └── service.yaml
├── ingress.yaml
├── monitoring/
│   ├── prometheus-config.yaml
│   ├── prometheus-deployment.yaml
│   ├── prometheus-service.yaml
│   ├── grafana-deployment.yaml
│   ├── grafana-service.yaml
│   └── dashboards/
└── hpa/
    ├── payment-service-hpa.yaml
    ├── ledger-service-hpa.yaml
    └── settlement-service-hpa.yaml
```

이 구조는 애플리케이션 배포와 모니터링 구성을 분리하면서도, 서비스별 책임이 한눈에 보이도록 정리한 예시입니다. 포트폴리오에서는 “배포 파일도 서비스 책임처럼 분리했다”는 점이 설계 의도를 설명하는 데 도움이 됩니다.

---

## 8. 기본 배포 순서

PayFlow의 Kubernetes 배포는 다음 순서를 권장합니다.

1. Namespace 생성  
2. ConfigMap / Secret 적용  
3. 각 서비스 Deployment / Service 적용  
4. Ingress 적용  
5. Prometheus / Grafana 적용  
6. rollout 상태 확인  
7. 메트릭 수집 및 대시보드 검증

예시 명령은 다음과 같습니다.

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/secret.yaml

kubectl apply -f k8s/payment-service/
kubectl apply -f k8s/ledger-service/
kubectl apply -f k8s/settlement-service/

kubectl apply -f k8s/ingress.yaml
kubectl apply -f k8s/monitoring/
```

배포 후에는 다음 명령으로 상태를 확인합니다.

```bash
kubectl get pods -n payflow
kubectl get svc -n payflow
kubectl get ingress -n payflow
kubectl rollout status deployment/payment-service -n payflow
kubectl rollout status deployment/ledger-service -n payflow
kubectl rollout status deployment/settlement-service -n payflow
```

Kubernetes Deployment는 rollout 상태와 revision history를 관리하며, PodTemplate이 바뀔 때 새 revision을 만들고 필요 시 rollback도 가능하게 합니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

---

## 9. Rolling Update 전략

PayFlow는 포트폴리오 관점에서도 “다운타임 없이 교체를 시도하는 배포 전략”을 보여주는 것이 중요하므로, 기본 전략을 `RollingUpdate`로 둡니다. Kubernetes Deployment는 기본적으로 RollingUpdate를 사용하며, 구버전 ReplicaSet을 점진적으로 줄이고 신버전 ReplicaSet을 늘리는 방식으로 업데이트를 수행합니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

### 권장 전략 예시

- `replicas: 2`
- `strategy.type: RollingUpdate`
- `maxUnavailable: 0`
- `maxSurge: 1`
- `revisionHistoryLimit: 10`

이 구성은 `payment-service`처럼 외부 요청을 받는 서비스에 특히 적합합니다.  
새 Pod가 하나 먼저 올라오고 준비가 확인된 뒤 기존 Pod를 줄이기 때문에, readiness probe가 정상 동작한다는 전제하에 서비스 공백을 줄일 수 있습니다. Kubernetes 문서상 `maxUnavailable`과 `maxSurge`는 rollout 중 가용성과 여유 용량을 조절하는 핵심 파라미터입니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

### Deployment 예시

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: payment-service
  namespace: payflow
spec:
  replicas: 2
  revisionHistoryLimit: 10
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxUnavailable: 0
      maxSurge: 1
  selector:
    matchLabels:
      app: payment-service
  template:
    metadata:
      labels:
        app: payment-service
    spec:
      containers:
        - name: payment-service
          image: your-registry/payflow-payment-service:latest
          ports:
            - containerPort: 8080
```

---

## 10. Probe 전략

PayFlow는 failure-scenarios 문서에서 설명한 것처럼 “실행 중이지만 실제로는 정상 처리할 수 없는 상태”를 중요하게 봅니다.  
그래서 Kubernetes probe를 단순 형식이 아니라, 서비스의 실제 책임에 맞춰 설정합니다. Kubernetes는 liveness, readiness, startup probe를 각각 다른 목적으로 사용하며, readiness는 트래픽 수신 가능 여부, liveness는 재시작이 필요한 비정상 상태, startup probe는 느린 초기화를 위한 안전장치로 설명합니다. [Source](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/)

### 10.1 Readiness Probe

Readiness probe는 서비스가 실제로 트래픽을 받을 준비가 되었는지 판단합니다.  
PayFlow에서는 Spring Boot Actuator의 `/actuator/health/readiness` 또는 `/actuator/health`를 사용하는 구성이 자연스럽습니다. readiness가 실패하면 Pod는 살아 있어도 Service 백엔드에서 제외됩니다. [Source](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/)

### 10.2 Liveness Probe

Liveness probe는 deadlock이나 내부 정지처럼 “재시작이 필요한 상태”를 감지합니다.  
특히 Kafka consumer 성격이 강한 서비스에서는 스레드가 살아 있으나 처리가 멈춘 상태를 포착하는 설계가 중요합니다. 다만 Kubernetes도 liveness probe를 잘못 설정하면 cascading failure를 유발할 수 있다고 경고하므로, 단순 느림을 실패로 판단하지 않도록 주의해야 합니다. [Source](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/)

### 10.3 Startup Probe

Startup probe는 초기화가 오래 걸리는 애플리케이션에 적합합니다.  
Spring Boot 애플리케이션이 DB 연결, Kafka consumer 준비, cache 초기화로 시간이 걸린다면 startup probe를 두고, 이것이 성공하기 전에는 liveness와 readiness가 개입하지 않게 하는 편이 안전합니다. [Source](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/)

### Probe 예시

```yaml
livenessProbe:
  httpGet:
    path: /actuator/health/liveness
    port: 8080
  initialDelaySeconds: 30
  periodSeconds: 10

readinessProbe:
  httpGet:
    path: /actuator/health/readiness
    port: 8080
  initialDelaySeconds: 15
  periodSeconds: 5

startupProbe:
  httpGet:
    path: /actuator/health
    port: 8080
  failureThreshold: 30
  periodSeconds: 5
```

---

## 11. 설정 분리 전략

PayFlow는 아키텍처 문서와 local-run 문서에서 이미 설정과 민감 정보를 분리하는 방향을 유지하고 있으므로, Kubernetes에서도 같은 원칙을 따릅니다. Kubernetes는 Secret과 ConfigMap을 통해 설정과 민감 정보를 이미지 재빌드 없이 분리·갱신할 수 있습니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### ConfigMap에 둘 항목 예시
- Spring profile
- Kafka bootstrap servers
- Redis host / port
- feature flag
- 메트릭 endpoint 노출 여부

### Secret에 둘 항목 예시
- PostgreSQL username/password
- 외부 API token
- 내부 signing key
- Grafana admin password

### ConfigMap 예시

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: payflow-config
  namespace: payflow
data:
  SPRING_PROFILES_ACTIVE: "k8s"
  KAFKA_BOOTSTRAP_SERVERS: "kafka:9092"
  REDIS_HOST: "redis"
  REDIS_PORT: "6379"
```

### Secret 예시

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: payflow-secret
  namespace: payflow
type: Opaque
stringData:
  POSTGRES_USER: "payflow"
  POSTGRES_PASSWORD: "change-me"
```

---

## 12. Service 와 Ingress 전략

`payment-service`는 외부 요청을 직접 받는 API 진입점이므로, Service와 Ingress를 통해 노출하는 것이 자연스럽습니다. 반면 `ledger-service`와 `settlement-service`는 내부 서비스 통신 또는 운영 목적 접근만 필요할 수 있으므로 ClusterIP 중심 구성이 적합합니다. Kubernetes는 Service를 통해 DNS 기반 서비스 디스커버리와 로드밸런싱을 제공합니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 권장 노출 방식

- `payment-service` → `ClusterIP + Ingress`
- `ledger-service` → `ClusterIP`
- `settlement-service` → `ClusterIP` 또는 내부 운영용 노출

### Service 예시

```yaml
apiVersion: v1
kind: Service
metadata:
  name: payment-service
  namespace: payflow
spec:
  selector:
    app: payment-service
  ports:
    - port: 80
      targetPort: 8080
  type: ClusterIP
```

---

## 13. 확장 전략

Kubernetes는 replica 수 조정과 수평 확장을 지원합니다. Deployment는 `.spec.replicas`를 통해 수동 스케일링할 수 있고, 필요하면 Horizontal Pod Autoscaler로 확장할 수 있습니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/) [Source](https://kubernetes.io/docs/concepts/overview/)

PayFlow에서는 다음 기준으로 설명하는 것이 자연스럽습니다.

- `payment-service`: 외부 요청량에 따라 replica 증가
- `ledger-service`: Kafka lag 증가 시 replica 조정 고려
- `settlement-service`: 배치성 처리량과 조회 트래픽을 기준으로 조정

다만 포트폴리오에서는 무조건 자동 확장을 구현하는 것보다, “어떤 기준으로 확장할지 알고 있다”는 설명이 더 중요할 수 있습니다.

### HPA 예시

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: payment-service-hpa
  namespace: payflow
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: payment-service
  minReplicas: 2
  maxReplicas: 5
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70
```

---

## 14. 롤백 전략

PayFlow는 장애 시나리오 문서에서 “잘못된 배포”를 중요한 운영 장애로 다루므로, deployment 문서에서도 rollback 전략을 명확히 남겨야 합니다. Kubernetes Deployment는 rollout history와 revision을 유지하고, `kubectl rollout undo`로 이전 안정 revision으로 되돌릴 수 있습니다. [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

### 운영 절차 예시

```bash
kubectl rollout history deployment/payment-service -n payflow
kubectl rollout undo deployment/payment-service -n payflow
```

이 전략의 핵심은 “배포를 빨리 한다”보다 “문제가 생겼을 때 빨리 원복할 수 있다”는 점입니다.  
특히 `payment-service`처럼 외부 요청을 받는 서비스는 새 버전 이상 징후가 보이면 즉시 rollback 가능한 구조가 중요합니다.

---

## 15. 모니터링 설계 방향

PayFlow의 모니터링은 “많이 수집하는 것”보다 “장애를 빨리 이해할 수 있는 메트릭을 보는 것”에 초점을 둡니다. Prometheus는 메트릭을 시계열 데이터로 수집하고 저장하며, HTTP pull 방식으로 대상 서비스를 scrape합니다. Grafana는 이러한 메트릭을 시각화하고, 메트릭·로그·트레이스를 탐색할 수 있는 대시보드 계층으로 사용됩니다. [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)

PayFlow에서 기본 모니터링 목적은 다음과 같습니다.

- API 응답 상태를 빠르게 파악
- 에러율 증가를 탐지
- Kafka 소비 지연 또는 처리 정체를 확인
- 정산 상태 전이가 정상 진행되는지 확인
- 배포 직후 새 버전이 실제로 안정적인지 검증

---

## 16. 모니터링 아키텍처

```mermaid
flowchart LR
    subgraph Services[PayFlow Services]
        PS[payment-service]
        LS[ledger-service]
        SS[settlement-service]
    end

    subgraph Monitoring[Monitoring Stack]
        PROM[Prometheus]
        GRAF[Grafana]
    end

    PS -->|/actuator/prometheus| PROM
    LS -->|/actuator/prometheus| PROM
    SS -->|/actuator/prometheus| PROM
    PROM --> GRAF
```

Prometheus는 instrumented job에서 메트릭을 scrape하고, 이를 시계열로 저장합니다. Grafana는 Prometheus를 데이터 소스로 사용해 그래프와 대시보드를 구성합니다. Prometheus는 outage 상황에서도 신뢰할 수 있는 독립형 모니터링 시스템을 지향하고, Grafana는 수집된 데이터를 이해하기 쉬운 시각 정보로 전환하는 데 강점이 있습니다. [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)

---

## 17. 메트릭 수집 전략

PayFlow는 Spring Boot Actuator + Prometheus exporter를 기준으로 메트릭을 노출하는 구성이 가장 자연스럽습니다.  
애플리케이션은 `/actuator/prometheus` 같은 endpoint를 열고, Prometheus가 이를 주기적으로 scrape합니다. Prometheus는 HTTP pull 방식으로 time series 데이터를 수집하고, label 기반으로 메트릭을 분류합니다. [Source](https://prometheus.io/docs/introduction/overview/)

### 우선 수집할 메트릭 예시

#### 공통 애플리케이션 메트릭
- HTTP 요청 수
- HTTP 응답 시간
- 4xx / 5xx 비율
- JVM 메모리 사용량
- CPU 사용량
- 스레드 상태
- readiness / liveness 상태

#### `payment-service` 중심 메트릭
- 승인 요청 수
- 승인 성공률 / 실패율
- `Idempotency-Key` 재사용 건수
- Redis 접근 실패 수
- Kafka 발행 실패 수

#### `ledger-service` 중심 메트릭
- 이벤트 소비 건수
- 원장 기록 성공 / 실패
- 중복 이벤트 감지 수
- 소비 지연 시간

#### `settlement-service` 중심 메트릭
- 정산 대상 생성 수
- 정산 실행 건수
- `READY`, `PROCESSING`, `COMPLETED`, `FAILED` 건수
- 정산 실패율

---

## 18. Prometheus 구성 예시

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: payment-service
    metrics_path: /actuator/prometheus
    static_configs:
      - targets: ["payment-service.payflow.svc.cluster.local:80"]

  - job_name: ledger-service
    metrics_path: /actuator/prometheus
    static_configs:
      - targets: ["ledger-service.payflow.svc.cluster.local:80"]

  - job_name: settlement-service
    metrics_path: /actuator/prometheus
    static_configs:
      - targets: ["settlement-service.payflow.svc.cluster.local:80"]
```

Prometheus는 대상 서비스를 static configuration 또는 service discovery 방식으로 찾을 수 있고, pull 모델로 scrape를 수행합니다. 메트릭은 timestamp와 label을 포함하는 time series로 저장됩니다. [Source](https://prometheus.io/docs/introduction/overview/)

---

## 19. Grafana 대시보드 구성

Grafana는 Prometheus에서 수집한 메트릭을 운영자가 빠르게 이해할 수 있는 형태로 보여주는 역할을 맡습니다. Grafana는 메트릭, 로그, 트레이스를 시각화하고 탐색할 수 있으며, TSDB 데이터를 그래프와 대시보드로 전환하는 데 강점을 가집니다. [Source](https://grafana.com/docs/grafana/latest/fundamentals/)

### 권장 대시보드 1: API Health Dashboard
- 요청 수
- 응답 시간 p95 / p99
- 에러율
- readiness 상태
- 배포 직후 응답 실패 비율

### 권장 대시보드 2: Payment Flow Dashboard
- 승인 요청 수
- 승인 성공/실패 비율
- 멱등키 재사용 비율
- Kafka 발행 성공/실패
- 취소 요청 수

### 권장 대시보드 3: Async Processing Dashboard
- Kafka 소비 건수
- consumer lag
- ledger 기록 실패 수
- settlement 실패 수
- 처리 지연 시간

### 권장 대시보드 4: Infrastructure Dashboard
- Pod restart count
- CPU / Memory 사용량
- Pod readiness 실패 수
- rollout 중 replica 변화
- namespace 단위 자원 사용량

이 정도 구성이면 포트폴리오에서 “배포했다”를 넘어서 “배포 후 상태를 어떻게 보는지 안다”는 메시지를 전달하기 좋습니다.

---

## 20. 알림 전략

Prometheus 생태계에는 Alertmanager가 포함될 수 있으며, Prometheus는 수집한 데이터를 기반으로 alert rule을 만들 수 있습니다. Prometheus는 time series 기반 모니터링과 alerting toolkit으로 설계되어 있습니다. [Source](https://prometheus.io/docs/introduction/overview/)

PayFlow에서 우선 고려할 알림은 다음과 같습니다.

- `payment-service` 5xx 비율 급증
- readiness 실패가 일정 시간 이상 지속
- Kafka 소비 지연 급증
- settlement 실패율 증가
- Pod restart count 급증
- Prometheus scrape 실패

포트폴리오 단계에서는 실제 Slack 연동까지 없어도 괜찮지만, “어떤 지표에 대해 어떤 임계치를 걸 것인가”를 문서화해두면 운영 감각을 보여주기 좋습니다.

---

## 21. 배포 후 검증 체크리스트

배포가 끝나면 아래 순서로 확인하는 것이 좋습니다.

### 21.1 Kubernetes 상태 확인
```bash
kubectl get pods -n payflow
kubectl get svc -n payflow
kubectl get ingress -n payflow
```

### 21.2 rollout 확인
```bash
kubectl rollout status deployment/payment-service -n payflow
kubectl rollout status deployment/ledger-service -n payflow
kubectl rollout status deployment/settlement-service -n payflow
```

### 21.3 probe 확인
```bash
kubectl describe pod <pod-name> -n payflow
```

### 21.4 API 기본 확인
```bash
curl http://<payment-service-host>/actuator/health
```

### 21.5 모니터링 확인
- Prometheus target이 `UP` 상태인지
- Grafana 대시보드에서 요청 수와 응답 시간이 보이는지
- 승인 API 호출 후 관련 메트릭이 반영되는지

이 순서는 deployment, probe, monitoring을 하나의 흐름으로 연결해 확인하기 위한 최소 체크리스트입니다.

---

## 22. 장애 시나리오와 배포 문서의 연결

이 문서는 `failure-scenarios.md`와 직접 연결됩니다.  
예를 들어 새 버전 배포 후 readiness probe 실패가 계속되면, Kubernetes는 준비되지 않은 Pod를 Service 백엔드에 넣지 않을 수 있습니다. liveness probe는 deadlock 같은 복구 가능한 비정상 상태에서 컨테이너 재시작을 유도할 수 있지만, 잘못 설정하면 cascading failure를 만들 수도 있습니다. 따라서 PayFlow는 배포 전략과 장애 대응 전략을 분리하지 않고 함께 설명합니다. [Source](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/) [Source](https://kubernetes.io/docs/concepts/overview/)

즉, deployment 문서는 “어떻게 올리는가”만이 아니라, “올린 뒤 문제를 어떻게 줄이고, 어떻게 관찰하며, 어떻게 원복하는가”까지 포함해야 완성됩니다.

---

## 23. 로컬 Kubernetes 데모 전략

PayFlow는 local-run 문서에서 Docker Compose 기반 검증을 기본으로 하지만, 포트폴리오 확장 시에는 `kind` 또는 `k3d`를 이용해 로컬 Kubernetes 클러스터를 만들어 배포 구조를 시연할 수 있습니다. Kubernetes는 개발용이든 운영용이든 동일한 리소스 모델을 사용하므로, 작은 로컬 클러스터에서도 Service, Deployment, rollout, probe, ConfigMap/Secret 구조를 충분히 설명할 수 있습니다. [Source](https://kubernetes.io/docs/concepts/overview/)

### 권장 시연 흐름

1. `kubectl apply -f k8s/`
2. `kubectl get pods -n payflow`
3. rollout status 확인
4. `payment-service` API 호출
5. Prometheus target 상태 확인
6. Grafana 대시보드에서 요청 수 증가 확인
7. 새 이미지 태그로 재배포 후 rollout 확인
8. 필요 시 rollback 시연

이 정도 흐름이면 “Kubernetes를 써봤다”가 아니라 “배포-관찰-복구 사이클을 이해한다”는 인상을 줄 수 있습니다.

---

## 24. 다른 문서와의 연결

이 문서는 지금까지 작성한 다른 문서와 다음처럼 연결됩니다.

- `README.md`: 프로젝트 전체 소개와 운영 확장성 메시지
- `docs/architecture.md`: 서비스, Redis, Kafka, Kubernetes의 역할 분리
- `docs/event-spec.md`: Kafka 이벤트 흐름이 배포된 서비스 간 어떻게 오가는지 설명
- `docs/api-spec.md`: 외부에 노출되는 API가 어떤 서비스에 매핑되는지 설명
- `docs/erd.md`: 각 서비스가 어떤 데이터 모델을 다루는지 설명
- `docs/failure-scenarios.md`: 배포 실패, probe 실패, 이벤트 지연, rollback 전략 설명
- `docs/local-run.md`: 로컬 실행과 Kubernetes 확장 실행 사이의 연결 설명

즉, README가 프로젝트의 큰 그림을 보여주고, architecture 문서가 구조를 설명한다면, 이 문서는 그 구조를 Kubernetes 위에 어떻게 안전하게 올리고 관찰할 것인지를 설명하는 역할을 합니다.

---

## 25. 한 문장 요약

PayFlow의 배포 문서는 `payment-service`, `ledger-service`, `settlement-service`를 Kubernetes Deployment와 Service로 분리 배포하고, ConfigMap·Secret·Ingress·probe·RollingUpdate·rollback 전략을 통해 운영 안정성을 확보하며, Prometheus와 Grafana로 API 상태, 이벤트 처리, 정산 흐름, Pod 건강 상태를 관찰할 수 있도록 정리한 문서입니다. [Source](https://kubernetes.io/docs/concepts/overview/) [Source](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/) [Source](https://kubernetes.io/docs/tasks/configure-pod-container/configure-liveness-readiness-startup-probes/) [Source](https://prometheus.io/docs/introduction/overview/) [Source](https://grafana.com/docs/grafana/latest/fundamentals/)
