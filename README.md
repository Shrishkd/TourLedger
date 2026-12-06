# TourLedger: Zero-Loss Booking & Payments Core

A group-tour booking and payments backend where **a booking reserves many suppliers at once and must fully succeed or
be fully compensated**, and every cent is recorded in a **double-entry ledger**. It is built to show (and prove under
load and chaos) distributed-systems fundamentals: sagas, the transactional outbox, CDC, idempotency, schema evolution,
resilience and observability.

> **Status: Phase 2 of 8.** booking-service and supplier-service run the booking saga (parallel holds → confirms)
> with idempotency, leases and resilience. Compensation execution lands in Phase 3. See the [roadmap](#roadmap).

## Guarantees

| | Guarantee | How |
|---|---|---|
| **G1** | No partial bookings | Orchestrated saga + compensations; aggregate refuses to fail while a supplier may hold inventory |
| **G2** | No lost events | Transactional outbox → Debezium CDC → Kafka (RF 3, min ISR 2, acks=all) |
| **G3** | No double charges / double effects | Idempotency keys on every hop + processed-event tables |
| **G4** | Money always balances | Double-entry journal + daily reconciliation |

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|JWT| gw[api-gateway]
    gw --> bs[booking-service<br/>saga orchestrator]
    gw --> ps[payment-service]
    gw --> ls[ledger-service]
    bs -->|HTTP + circuit breaker| ss[supplier-service]
    bs & ps & ls -->|outbox| dbz[Debezium]
    dbz --> k{{Kafka x3 KRaft}}
    k --> ps & bs & ls & ns[notification-service]
```

Full design: **[docs/architecture.md](docs/architecture.md)**, with sequence diagrams, the failure matrix and
delivery semantics per hop.

| Doc | What's inside |
|---|---|
| [Architecture](docs/architecture.md) | Context, services, saga flows, failure matrix, scaling, observability |
| [Domain model](docs/domain-model.md) | Aggregates, state machines, invariants, working-day cancellation rules, chart of accounts |
| [Event catalogue](docs/event-catalogue.md) | Topics, messages, envelope, outbox table, schema evolution rules |
| [ADRs](docs/adr/README.md) | 11 decisions with alternatives and trade-offs |

## Tech stack

Java 21 (virtual threads) · Spring Boot 3.5 · Spring Cloud Gateway 2025.0 · Apache Kafka 4.3 (KRaft) · Debezium 3.7 ·
Confluent Schema Registry + Avro · PostgreSQL 17 (DB per service) · Redis 8 · Flyway · Resilience4j ·
OpenTelemetry · Prometheus · Grafana · Tempo · Docker Compose · Kubernetes + Helm · GitHub Actions ·
JUnit 5 · ArchUnit · Testcontainers · k6

## Quick start

Prerequisites: Docker Desktop (≈ 6 GB RAM for Docker), JDK 21 (or no JDK at all; see below).

```bash
# 1. Start the platform (Kafka x3, Schema Registry, Kafka Connect/Debezium, Postgres, Redis, Kafka UI)
docker compose up -d

# 2. Watch it become healthy (kafka-init exits 0 after creating topics)
docker compose ps

# 3. Build and run all tests
./mvnw verify                 # Windows: mvnw.cmd verify
```

No JDK installed? Build inside a container:

```bash
docker run --rm -v "$PWD":/workspace -w /workspace maven:3.9-eclipse-temurin-21 mvn -B verify
```

| Endpoint | URL |
|---|---|
| Kafka UI (topics, schemas, connectors) | http://localhost:8090 |
| Schema Registry | http://localhost:8081 |
| Kafka Connect REST | http://localhost:8083 |
| Kafka bootstrap (from host) | `localhost:19092,localhost:29092,localhost:39092` |
| Postgres | `localhost:5432` (`booking/booking` → `booking_db`, ...) |

Stop with `docker compose down` (add `-v` to wipe the database volume).

### Try the booking saga (Phase 2)

Only Postgres is needed for Phase 2: `docker compose up -d postgres`. Then, in two terminals:

```bash
./mvnw -pl services/supplier-service -am spring-boot:run      # :8102, seeds 2027 inventory
./mvnw -pl services/booking-service  -am spring-boot:run      # :8101, seeds demo tour EU-CLASSIC-27
```

```bash
# Book the demo tour: hotel + coach in Paris (FR), guide in Brussels (BE). 202 Accepted + Location.
curl -i -X POST localhost:8101/api/v1/bookings   -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-order-0001' -d '{
  "tourId": "7f3c0000-0000-4000-8000-000000000001", "customerId": "agency-42",
  "lines": [
    {"segmentId": "7f3c0000-0000-4000-8000-0000000000a1", "supplierType": "HOTEL", "supplierId": "HTL-PAR-001",
     "productCode": "DBL-STD", "serviceDate": "2027-05-03", "quantity": 20,
     "unitCost": {"amount": "100.00", "currency": "EUR"}, "unitSellPrice": {"amount": "130.00", "currency": "EUR"},
     "cancellationPolicy": {"freeCancellationWorkingDays": 3, "penaltyPercentAfterDeadline": 50}},
    {"segmentId": "7f3c0000-0000-4000-8000-0000000000a1", "supplierType": "COACH", "supplierId": "BUS-FR-42",
     "productCode": "COACH-49", "serviceDate": "2027-05-04", "quantity": 1,
     "unitCost": {"amount": "800.00", "currency": "EUR"}, "unitSellPrice": {"amount": "1000.00", "currency": "EUR"},
     "cancellationPolicy": {"freeCancellationWorkingDays": 1, "penaltyPercentAfterDeadline": 100}},
    {"segmentId": "7f3c0000-0000-4000-8000-0000000000b1", "supplierType": "GUIDE", "supplierId": "GDE-BRU-7",
     "productCode": "FULL-DAY-EN", "serviceDate": "2027-05-07", "quantity": 1,
     "unitCost": {"amount": "250.00", "currency": "EUR"}, "unitSellPrice": {"amount": "300.00", "currency": "EUR"},
     "cancellationPolicy": {"freeCancellationWorkingDays": 2, "penaltyPercentAfterDeadline": 100}}]}'

curl localhost:8101/api/v1/bookings/{id}                                         # PENDING → CONFIRMED, saga progress
curl 'localhost:8101/api/v1/bookings/{id}/cancellation-quote?date=2027-04-30'    # penalties on supplier working days

# Make suppliers misbehave and watch the saga retry with the same keys (see "saga.lastError"):
curl -X PUT localhost:8102/api/v1/admin/simulation -H 'Content-Type: application/json'   -d '{"defaults": {"minLatencyMs": 20, "maxLatencyMs": 80, "errorRate": 0.5, "timeoutRate": 0.1, "lostResponseRate": 0.1}}'
```

Swagger UI: http://localhost:8101/swagger-ui.html (booking) and http://localhost:8102/swagger-ui.html (supplier).
Circuit breakers: http://localhost:8101/actuator/circuitbreakers.

## Repository layout

```
libs/shared-kernel      Money, WorkingDayCalendar (no dependencies)
libs/event-schemas      Avro schemas = event catalogue as code (+ convention tests)
services/*              six Spring Boot services, hexagonal packages (domain / application / adapter)
infra/                  topic script, Postgres init, Debezium connector configs
docs/                   architecture, domain model, event catalogue, ADRs
```

## What Phase 1 delivers

- **Domain model, implemented and tested**: `Tour`, `Booking` aggregate with line and booking state machines
  (no-partial-booking invariant), cancellation policies on **supplier-country working days**, exact `Money`.
- **Event catalogue as code**: 11 Avro messages + shared types, with `SchemaConventionsTest` enforcing evolution rules.
- **Architecture rules as tests**: ArchUnit keeps the domain free of Spring, persistence and Kafka.
- **Local platform**: 3-broker KRaft Kafka (RF 3 / min ISR 2), Schema Registry (FULL_TRANSITIVE), Debezium Connect,
  Postgres with logical replication and one database + role per service, Redis, Kafka UI.
- **Service skeletons** for all six services with health probes and smoke tests.

## What Phase 2 delivers

- **supplier-service**: inventory per product/day with optimistic locking + DB `CHECK` (no overbooking, proven by a
  40-thread race test), idempotent holds keyed by the caller (`PUT /holds/{key}`, body fingerprint, 422 on key
  reuse), hold TTL + expiry sweeper, release tombstones, and **fault injection** (latency, errors, timeouts,
  lost responses) per supplier type at runtime.
- **booking-service**: tours and bookings REST API (202 Accepted + `Idempotency-Key`), and the **saga happy path**:
  parallel holds on virtual threads, then confirms, persisted step by step
  (intent → call → outcome) with leases, `SKIP LOCKED` recovery and version fencing
  ([ADR-0011](docs/adr/0011-saga-execution-and-resilience.md)).
- **Unknown ≠ failure**: timeouts/5xx/open circuit leave the line `HOLD_REQUESTED` and are retried with the same key;
  definitive rejections park the saga in `COMPENSATING` (executed in Phase 3; hold TTL is the safety net).
- **Resilience4j** retry → circuit breaker → bulkhead per supplier type; RFC 9457 problem details; OpenAPI.
- **Plain JDBC** with explicit SQL ([ADR-0010](docs/adr/0010-plain-jdbc-over-jpa.md)); Flyway migrations + demo seeds.
- **Tests**: Testcontainers Postgres for both services, WireMock-driven saga ITs for 503 storms, timeouts (lost
  responses), rejections and refused confirms, working-day cancellation quotes.

## Roadmap

| Phase | Scope | Status |
|---|---|---|
| 1 | Architecture, domain model, event catalogue, skeleton, local infra | ✅ |
| 2 | booking-service + supplier-service, saga happy path | ✅ |
| 3 | Compensation, outbox + Debezium, idempotent consumers, retries, DLT + replay | ⏳ |
| 4 | payment-service + ledger-service, double-entry, reconciliation | ⏳ |
| 5 | Gateway, Keycloak JWT, Redis rate limiting, notification-service | ⏳ |
| 6 | OpenTelemetry, Prometheus, Grafana, Tempo dashboards | ⏳ |
| 7 | k6 load tests (target ≥ 1,000 bookings/s), chaos tests, results report | ⏳ |
| 8 | Kubernetes + Helm, GitHub Actions CI/CD, final polish | ⏳ |
