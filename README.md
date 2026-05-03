# FinFlow Connect

**FinFlow Connect** is a Spring Boot backend project that simulates a fintech payment integration platform.

The goal of this project is to demonstrate real backend engineering skills around **REST APIs, payment flows, SQL, system integration, ledger accounting, idempotency, Kafka events, webhooks, reconciliation, testing, and observability**.

This is not a simple CRUD application. The project is designed to model realistic backend problems found in fintech, banking, payment platforms, SaaS integrations, and data-flow-heavy systems.

---

## 1. Project Objective

FinFlow Connect allows users to:

* Create customers and accounts.
* Initiate payments from an internal account to an external beneficiary.
* Track payment statuses through asynchronous provider callbacks.
* Maintain a financial ledger for traceability and audit.
* Prevent duplicate payment execution using idempotency keys.
* Publish payment lifecycle events through Kafka.
* Reconcile internal payment records with external provider data.
* Expose clean REST APIs documented with Swagger/OpenAPI.
* Run the full stack locally using Docker Compose.

The project is designed to demonstrate backend development skills with a strong focus on **system integration** and **data consistency**.

---

## 2. Why This Project

Fintech systems are rarely just CRUD applications. They usually involve:

* Transactional consistency.
* External API integration.
* Asynchronous processing.
* Idempotent operations.
* Audit trails.
* Data reconciliation.
* Error handling and retry logic.
* Monitoring and observability.
* Secure APIs.

FinFlow Connect is built around these real-world concerns.

It complements a data/API project like **MarketPulse** by focusing on a different backend dimension:

| Project         | Main Focus                                                                |
| --------------- | ------------------------------------------------------------------------- |
| MarketPulse     | API ingestion, data pipeline, market data, transformation, monitoring     |
| FinFlow Connect | Transactional backend, payment integration, ledger, Kafka, reconciliation |

Together, these projects demonstrate a profile oriented toward:

* Backend APIs.
* Data flows.
* System integration.
* SQL and data quality.
* Fintech/business-critical systems.

---

## 3. Functional Scope

### 3.1 Customer Management

The platform allows customer creation and retrieval.

Example endpoints:

```http
POST /api/customers
GET /api/customers/{customerId}
GET /api/customers
```

Main concepts:

* Customer identity.
* Customer status.
* Creation date.
* Relationship between customers and accounts.

---

### 3.2 Account Management

The platform allows users to create and manage accounts.

Example endpoints:

```http
POST /api/accounts
GET /api/accounts/{accountId}
GET /api/customers/{customerId}/accounts
```

Each account contains:

* Account ID.
* Customer ID.
* Currency.
* Current balance.
* Account status.
* Creation timestamp.

Example account statuses:

```text
ACTIVE
BLOCKED
CLOSED
```

---

### 3.3 Payment Initiation

The platform allows a payment to be initiated from an internal account to an external beneficiary.

Example endpoint:

```http
POST /api/payments
```

Example request:

```json
{
  "sourceAccountId": "acc_001",
  "targetIban": "FR7612345678901234567890185",
  "amount": 250.00,
  "currency": "EUR",
  "idempotencyKey": "req-2026-001"
}
```

The payment initiation flow should:

1. Validate the request payload.
2. Check that the source account exists.
3. Check that the source account is active.
4. Check that the account currency matches the payment currency.
5. Check that the balance is sufficient.
6. Check the idempotency key.
7. Create a payment record with status `PENDING`.
8. Create ledger entries.
9. Publish a `PaymentInitiated` event to Kafka.
10. Call or simulate an external payment provider.
11. Return the payment response.

Example payment statuses:

```text
PENDING
ACCEPTED
REJECTED
PROCESSING
SETTLED
FAILED
CANCELLED
```

---

### 3.4 Ledger Accounting

FinFlow Connect should not only update account balances. It should also create ledger entries for traceability.

Example ledger entries for a payment of 250 EUR:

| payment_id | account_id         | direction | amount | currency |
| ---------- | ------------------ | --------: | -----: | -------- |
| pay_001    | acc_001            |     DEBIT | 250.00 | EUR      |
| pay_001    | settlement_account |    CREDIT | 250.00 | EUR      |

The ledger allows the system to keep an auditable history of financial movements.

Key concepts:

* Debit and credit entries.
* Transaction reference.
* Account reference.
* Timestamp.
* Immutable financial history.
* Internal consistency checks.

Possible ledger directions:

```text
DEBIT
CREDIT
```

---

### 3.5 Idempotency

Payment APIs must be idempotent.

If the same request is sent twice with the same idempotency key, the system must not create two payments.

Example:

```http
POST /api/payments
Idempotency-Key: req-2026-001
```

If the request is replayed, the system should return the original response instead of executing the payment again.

Possible `idempotency_keys` table fields:

```text
id
idempotency_key
request_hash
response_body
http_status
created_at
expires_at
```

This demonstrates a key backend concept used in payment systems and APIs.

---

### 3.6 External Payment Provider Simulator

The project includes a simulated external payment provider.

This can be implemented as:

* A separate Spring Boot module.
* A separate controller inside the same application.
* A mock service used for integration testing.

Example provider endpoints:

```http
POST /provider/payments
GET /provider/payments/{externalReference}
```

The provider can return different statuses:

```text
ACCEPTED
REJECTED
PROCESSING
SETTLED
FAILED
```

The simulator should help demonstrate how the application handles external integration problems such as:

* Timeout.
* Rejection.
* Invalid response.
* Delayed settlement.
* Duplicate callback.
* Unknown external reference.

---

### 3.7 Webhook Handling

The external provider can notify FinFlow Connect when a payment status changes.

Example endpoint:

```http
POST /api/webhooks/payment-status
```

Example payload:

```json
{
  "externalReference": "ext_789",
  "status": "SETTLED",
  "settledAt": "2026-05-04T15:30:00Z"
}
```

The webhook flow should:

1. Validate the payload.
2. Find the internal payment using the external reference.
3. Update the payment status.
4. Publish a Kafka event.
5. Create an audit log.
6. Avoid duplicate processing if the same webhook is received twice.

Possible events:

```text
PaymentAccepted
PaymentRejected
PaymentSettled
PaymentFailed
```

---

### 3.8 Kafka Event-Driven Flow

FinFlow Connect publishes events when important business actions happen.

Example Kafka topics:

```text
payment-events
audit-events
reconciliation-events
```

Example event:

```json
{
  "eventType": "PaymentSettled",
  "paymentId": "pay_001",
  "externalReference": "ext_789",
  "amount": 250.00,
  "currency": "EUR",
  "occurredAt": "2026-05-04T15:30:00Z"
}
```

Kafka is used to demonstrate:

* Asynchronous processing.
* Event-driven architecture.
* Integration between modules.
* Decoupling between business actions and secondary processing.

A Kafka consumer can be implemented to:

* Create audit logs.
* Feed a reporting table.
* Trigger reconciliation checks.
* Generate notification records.

---

### 3.9 Reconciliation Module

The reconciliation module compares internal payment records with external provider data.

Example endpoint:

```http
POST /api/reconciliation/run
GET /api/reconciliation/mismatches
```

The reconciliation process can detect:

* Internal payment is `PENDING` but provider says `SETTLED`.
* Internal payment is `SETTLED` but provider says `FAILED`.
* Amount mismatch.
* Currency mismatch.
* Payment exists internally but not externally.
* Payment exists externally but not internally.
* Duplicate external reference.

Example mismatch record:

```json
{
  "paymentId": "pay_001",
  "externalReference": "ext_789",
  "mismatchType": "STATUS_MISMATCH",
  "internalStatus": "PENDING",
  "externalStatus": "SETTLED",
  "detectedAt": "2026-05-04T18:00:00Z"
}
```

This module demonstrates:

* SQL analysis.
* Data quality controls.
* Batch processing.
* Business rule validation.
* Integration monitoring.

---

### 3.10 Audit Logging

Important operations should be auditable.

Examples of auditable events:

* Customer created.
* Account created.
* Payment initiated.
* Payment status updated.
* Webhook received.
* Reconciliation mismatch detected.
* Idempotent request replayed.

Possible audit log fields:

```text
id
event_type
entity_type
entity_id
payload
created_at
created_by
```

---

## 4. Technical Stack

### Backend

```text
Java 21
Spring Boot 3
Spring Web
Spring Data JPA
Spring Validation
Spring Security
Spring Kafka
```

### Database

```text
PostgreSQL
Flyway
SQL
JPA/Hibernate
```

### Messaging

```text
Apache Kafka
Kafka Producer
Kafka Consumer
```

### Cache / Optional Technical Component

```text
Redis
```

Possible Redis usage:

* Cache account balances.
* Store short-lived idempotency keys.
* Implement simple rate limiting.

### Documentation

```text
Swagger / OpenAPI
Springdoc OpenAPI
```

### Testing

```text
JUnit 5
Mockito
MockMvc
Testcontainers
PostgreSQL Testcontainer
Kafka Testcontainer
```

### DevOps / Runtime

```text
Docker
Docker Compose
GitHub Actions
```

### Observability

```text
Spring Boot Actuator
Micrometer
Structured logs
Optional: Prometheus + Grafana
```

---

## 5. Architecture

The recommended architecture is a **modular monolith**.

This keeps the project realistic and maintainable while still showing clean separation of responsibilities.

```text
finflow-connect
│
├── customer
│   ├── controller
│   ├── service
│   ├── repository
│   ├── entity
│   └── dto
│
├── account
│   ├── controller
│   ├── service
│   ├── repository
│   ├── entity
│   └── dto
│
├── payment
│   ├── controller
│   ├── service
│   ├── repository
│   ├── entity
│   ├── dto
│   └── mapper
│
├── ledger
│   ├── service
│   ├── repository
│   ├── entity
│   └── dto
│
├── provider
│   ├── client
│   ├── simulator
│   └── dto
│
├── webhook
│   ├── controller
│   ├── service
│   └── dto
│
├── reconciliation
│   ├── controller
│   ├── service
│   ├── repository
│   ├── entity
│   └── dto
│
├── idempotency
│   ├── service
│   ├── repository
│   └── entity
│
├── audit
│   ├── service
│   ├── repository
│   └── entity
│
├── event
│   ├── producer
│   ├── consumer
│   └── dto
│
├── security
│   ├── config
│   ├── jwt
│   └── user
│
└── common
    ├── exception
    ├── validation
    ├── config
    └── util
```

---

## 6. Domain Model

### Customer

```text
customer_id
first_name
last_name
email
status
created_at
updated_at
```

### Account

```text
account_id
customer_id
iban
currency
balance
status
created_at
updated_at
```

### Payment

```text
payment_id
source_account_id
target_iban
amount
currency
status
external_reference
idempotency_key
created_at
updated_at
settled_at
```

### LedgerEntry

```text
ledger_entry_id
payment_id
account_id
direction
amount
currency
created_at
```

### IdempotencyKey

```text
id
idempotency_key
request_hash
response_body
http_status
created_at
expires_at
```

### AuditLog

```text
audit_log_id
event_type
entity_type
entity_id
payload
created_at
```

### ReconciliationMismatch

```text
mismatch_id
payment_id
external_reference
mismatch_type
internal_status
external_status
internal_amount
external_amount
detected_at
resolved
```

---

## 7. Database Design

The database schema is managed using Flyway migrations.

Example migration files:

```text
V1__create_customers_table.sql
V2__create_accounts_table.sql
V3__create_payments_table.sql
V4__create_ledger_entries_table.sql
V5__create_idempotency_keys_table.sql
V6__create_audit_logs_table.sql
V7__create_reconciliation_mismatches_table.sql
```

Important database concepts to demonstrate:

* Primary keys.
* Foreign keys.
* Unique constraints.
* Indexes.
* Transactional consistency.
* Data integrity.

Recommended constraints:

```text
unique(account.iban)
unique(payment.external_reference)
unique(payment.idempotency_key)
foreign key payment.source_account_id -> account.account_id
foreign key ledger_entry.payment_id -> payment.payment_id
foreign key ledger_entry.account_id -> account.account_id
```

Recommended indexes:

```text
idx_payment_status
idx_payment_external_reference
idx_payment_created_at
idx_ledger_payment_id
idx_audit_entity
idx_reconciliation_payment_id
```

---

## 8. API Design

### Customer APIs

```http
POST /api/customers
GET /api/customers/{customerId}
GET /api/customers
```

### Account APIs

```http
POST /api/accounts
GET /api/accounts/{accountId}
GET /api/customers/{customerId}/accounts
```

### Payment APIs

```http
POST /api/payments
GET /api/payments/{paymentId}
GET /api/accounts/{accountId}/payments
```

### Webhook APIs

```http
POST /api/webhooks/payment-status
```

### Reconciliation APIs

```http
POST /api/reconciliation/run
GET /api/reconciliation/mismatches
PATCH /api/reconciliation/mismatches/{mismatchId}/resolve
```

### Health and Monitoring

```http
GET /actuator/health
GET /actuator/metrics
```

### Swagger

After running the application, the API documentation should be available at:

```http
http://localhost:8080/swagger-ui.html
```

or:

```http
http://localhost:8080/swagger-ui/index.html
```

---

## 9. Business Rules

### Account Rules

* A payment can only be initiated from an `ACTIVE` account.
* The source account must have sufficient balance.
* The payment currency must match the source account currency.
* Closed accounts cannot initiate payments.

### Payment Rules

* Payment amount must be strictly positive.
* Target IBAN must be valid.
* Idempotency key is mandatory for payment initiation.
* A rejected payment must not be settled.
* A settled payment must not be updated to pending.
* Duplicate webhooks must not create duplicate side effects.

### Ledger Rules

* Every payment must create ledger entries.
* Ledger entries should be immutable.
* The sum of debit and credit entries for a payment should be consistent.
* Ledger entries must be linked to a payment.

### Reconciliation Rules

* Internal and external statuses must be compatible.
* Internal and external amounts must match.
* Internal and external currencies must match.
* Unknown external references should be flagged.

---

## 10. Error Handling

The project should expose clean error responses.

Example:

```json
{
  "timestamp": "2026-05-04T18:00:00Z",
  "status": 400,
  "error": "Bad Request",
  "message": "Insufficient balance",
  "path": "/api/payments"
}
```

Recommended exception types:

```text
CustomerNotFoundException
AccountNotFoundException
InsufficientBalanceException
InvalidPaymentStatusException
DuplicateIdempotencyKeyException
ExternalProviderException
WebhookValidationException
ReconciliationException
```

Use a global exception handler:

```text
@RestControllerAdvice
```

---

## 11. Security

Security can be added progressively.

Recommended scope:

* Spring Security.
* JWT authentication.
* Role-based access control.

Example roles:

```text
ADMIN
USER
SYSTEM
```

Example authorization logic:

| Role   | Permissions                                |
| ------ | ------------------------------------------ |
| ADMIN  | Manage customers, accounts, reconciliation |
| USER   | View own accounts and payments             |
| SYSTEM | Send provider callbacks or system events   |

For the first version, security can be simplified to keep the MVP achievable.

---

## 12. Testing Strategy

Testing is a major part of this project.

### Unit Tests

Focus areas:

* Payment validation.
* Balance checks.
* Status transitions.
* Idempotency logic.
* Reconciliation rules.

### Integration Tests

Use Testcontainers for:

* PostgreSQL.
* Kafka.
* Redis, if used.

Test examples:

```text
shouldCreatePaymentWhenAccountHasSufficientBalance
shouldRejectPaymentWhenBalanceIsInsufficient
shouldReturnSameResponseForDuplicateIdempotencyKey
shouldUpdatePaymentStatusWhenWebhookReceived
shouldDetectStatusMismatchDuringReconciliation
shouldPublishKafkaEventWhenPaymentSettled
```

### API Tests

Use MockMvc to test:

* HTTP status codes.
* Request validation.
* Response payloads.
* Error responses.

---

## 13. Observability

The project should include basic observability features:

* Spring Boot Actuator health checks.
* Structured logs.
* Request correlation ID.
* Payment lifecycle logs.
* Kafka event logs.
* Reconciliation execution logs.

Optional metrics:

```text
number of payments initiated
number of payments settled
number of payments failed
number of reconciliation mismatches
average provider response time
```

Optional dashboard stack:

```text
Prometheus
Grafana
```

---

## 14. Local Development

### Prerequisites

```text
Java 21
Maven
Docker
Docker Compose
Git
```

### Run infrastructure

```bash
docker compose up -d
```

### Run the application

```bash
mvn spring-boot:run
```

### Run tests

```bash
mvn test
```

### Build the project

```bash
mvn clean package
```

---

## 15. Docker Compose Services

The local environment should include:

```text
PostgreSQL
Kafka
Zookeeper or Kafka KRaft mode
Redis
Optional: Prometheus
Optional: Grafana
```

Example services:

```text
postgres:5432
kafka:9092
redis:6379
finflow-connect:8080
```

---

## 16. Development Roadmap

### Phase 1 — MVP Backend

* Initialize Spring Boot project.
* Add PostgreSQL and Flyway.
* Implement Customer API.
* Implement Account API.
* Implement Payment API.
* Implement ledger entries.
* Add Swagger/OpenAPI.
* Add global exception handling.
* Add basic unit tests.

### Phase 2 — Integration Layer

* Add external payment provider simulator.
* Add webhook endpoint.
* Add idempotency mechanism.
* Add Kafka producer for payment events.
* Add audit logs.
* Add integration tests.

### Phase 3 — Reconciliation and Data Quality

* Add reconciliation job.
* Add reconciliation mismatch table.
* Add mismatch retrieval API.
* Add SQL-based consistency checks.
* Add Kafka consumer for reporting or audit.

### Phase 4 — Security and Observability

* Add Spring Security.
* Add JWT authentication.
* Add role-based access control.
* Add Actuator metrics.
* Add structured logs.
* Add optional Prometheus/Grafana.

### Phase 5 — Production-Readiness Improvements

* Add Testcontainers.
* Add GitHub Actions CI.
* Add Docker image build.
* Add more edge case tests.
* Add README diagrams.
* Add API examples.

---

## 17. Key Learning Goals

This project is designed to strengthen and demonstrate:

* Java backend development.
* Spring Boot architecture.
* REST API design.
* SQL and relational modeling.
* Transaction management.
* Data consistency.
* Kafka/event-driven architecture.
* API integration.
* Webhook handling.
* Idempotency.
* Reconciliation and data quality.
* Testing with Testcontainers.
* Docker-based local environments.
* Technical documentation.

---

## 18. Interview Pitch

A short way to explain the project in an interview:

> FinFlow Connect is a Spring Boot fintech backend project that simulates a payment integration platform. It includes REST APIs for customers, accounts and payments, PostgreSQL persistence, Flyway migrations, transaction management, ledger entries, idempotency, Kafka events, provider webhooks, audit logging and reconciliation checks. The goal was to work on realistic backend and integration problems rather than a simple CRUD application.

A more detailed version:

> I built FinFlow Connect to demonstrate backend engineering skills in a fintech context. The system allows payment initiation from internal accounts to external beneficiaries, tracks payment statuses asynchronously through webhooks, writes ledger entries for auditability, publishes Kafka events, and runs reconciliation checks between internal and external payment data. I used Spring Boot, PostgreSQL, Flyway, Kafka, Docker, Swagger/OpenAPI and planned integration tests with Testcontainers.

---

## 19. Repository Goals

This repository should show:

* Clean backend structure.
* Clear business rules.
* Strong README documentation.
* Realistic API design.
* Good SQL modeling.
* Tests and error handling.
* Docker-based setup.
* Integration-oriented thinking.

The target is not to build a production payment system, but to demonstrate a strong understanding of the technical foundations behind one.

---

## 20. Disclaimer

This project is for educational and portfolio purposes only.

It is not a real banking or payment processing system and must not be used to process real financial transactions.

---

## 21. Future Improvements

Possible future enhancements:

* Multi-currency support.
* FX conversion service.
* Outbox pattern for reliable Kafka publishing.
* Retry mechanism with Resilience4j.
* Dead-letter topic for failed events.
* Advanced reconciliation reports.
* Admin dashboard.
* OAuth2 integration.
* Kubernetes deployment.
* Cloud deployment on AWS.
* OpenTelemetry tracing.

---

## 22. Suggested Repository Description

```text
Spring Boot fintech backend for payment integration, ledger accounting, Kafka events, webhooks, idempotency and reconciliation.
```

---

## 23. Suggested GitHub Topics

```text
spring-boot
java
postgresql
kafka
redis
fintech
payments
ledger
rest-api
openapi
swagger
docker
testcontainers
microservices
system-integration
data-quality
reconciliation
```
