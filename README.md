# Razorpay-inspired payment gateway

![Java 23](https://img.shields.io/badge/Java-23-315D83) ![Spring Boot 4.0.8](https://img.shields.io/badge/Spring_Boot-4.0.8-487F32) ![PostgreSQL 18](https://img.shields.io/badge/PostgreSQL-18-336791) ![Redis 7](https://img.shields.io/badge/Redis-7-A93226) ![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-event_streaming-333333)

A modular Java backend that follows a merchant payment from order creation through authorization, capture, webhook delivery, and settlement. It addresses three distinct questions: **Did the customer pay? Did the merchant receive the notification? Has the merchant been paid out?** Each has its own persisted state, so a failed webhook can be retried after a successful capture, and a captured payment can await settlement.

One Spring Boot application hosts the merchant, payment, vault, and operations modules. Clients interact through HTTP. Bank authorizations and transfers run through in-process simulators, making it possible to exercise both successful and failed transactions locally.

## Contents

[Application demo](#application-demo) · [Key features](#key-features) · [Architecture](#architecture) · [Technology and project structure](#technology-and-project-structure) · [Business workflows](#business-workflows) · [Database design](#database-design) · [Security](#security) · [Engineering and failure handling](#engineering-and-failure-handling) · [API overview](#api-overview) · [Getting started](#getting-started) · [Testing](#testing) · [Evolution to microservices](#evolution-to-microservices)

## Application demo

| Planned media | What to look for |
|---|---|
| Payment flow GIF *(pending)* | A merchant creates an order, initiates a UPI payment, and receives a status-change webhook after simulated capture. |
| Application screenshots *(pending)* | The API request and response, the recorded payment transitions, and the resulting webhook or settlement record. |

The monolith is an API application. The [local walkthrough](#exercise-a-payment) uses an HTTP client and the included webhook receiver. The browser checkout belongs to the microservices edition.

## Key features

| Domain | Capabilities |
|---|---|
| Merchant management | Merchant and owner registration, JWT login, test/live API-key issuance and rotation, customer lookup within a merchant, webhook targets and event subscriptions. |
| Payment acceptance | Orders in integer minor units, multiple attempts per order, card/UPI/net-banking routing, simulated authorization, automatic capture on approval, and payment transition history. |
| Card vault | PAN validation and tokenization, per-card encryption keys, masked display metadata, and a token-based charge path. |
| Merchant operations | Signed webhook delivery with delayed retries and dead-letter records. Settlement batches link captured payments to a merchant payout and record its fee, GST, net amount, and outcome. |

## Architecture

```mermaid
flowchart LR
    Client[Merchant API client] --> Security
    subgraph App["Spring Boot application"]
        Security[Security filters]
        Merchant[Merchant]
        Payment[Payment]
        Vault[Card vault]
        Ops[Operations]
        Sim[Bank simulators]
        Poller[Outbox poller]
        Security --> Merchant
        Security --> Payment
        Security --> Vault
        Payment -->|Customer lookup| Merchant
        Payment -->|Token-based card charge| Vault
        Sim -->|Authorization result| Payment
        Sim -->|Transfer result| Ops
        Ops -->|Captured payments| Payment
        Ops -->|Active merchants and subscriptions| Merchant
    end
    Merchant --> DB[(PostgreSQL)]
    Payment --> DB
    Vault --> DB
    Ops --> DB
    DB -->|Pending outbox rows| Poller
    Poller --> Kafka[(Kafka)]
    Kafka -->|Domain events| Ops
    Security --> Redis[(Redis)]
    Ops -->|Due webhook deliveries| Redis
    Ops -->|Signed HTTP POST| Target[Merchant webhook endpoint]
```

The synchronous path establishes the merchant identity and commits the order or payment change. A database outbox carries that change across the asynchronous boundary. Kafka publication and merchant HTTP delivery can therefore happen after the API transaction commits. Settlement independently selects eligible payments from PostgreSQL.

## Technology and project structure

| Layer | Implementation |
|---|---|
| HTTP and security | Spring Boot 4.0.8, Spring MVC, Jakarta Bean Validation, Spring Security, JJWT and BCrypt |
| Persistence | PostgreSQL, Spring Data JPA, Hibernate, JSONB, JPA auditing |
| Messaging and coordination | Spring Kafka, Spring Data Redis, Redis sorted sets and Lua scripts |
| Build and tests | Java 23, Maven Wrapper, Lombok, MapStruct, JUnit Jupiter and Spring Boot Test |
| Local infrastructure | Docker Compose for PostgreSQL, Redis and Kafka, with optional RedisInsight and Confluent Control Center |

Packages below are relative to [`src/main/java/com/project/razorpay`](src/main/java/com/project/razorpay).

| Location | Where to start reading |
|---|---|
| [`merchant/`](src/main/java/com/project/razorpay/merchant) | Controllers, authentication filters, request-scoped merchant identity, API-key cache, customers and webhook configuration |
| [`payment/`](src/main/java/com/project/razorpay/payment) | Order and payment services, method adapters, processor strategies, state machine, callback simulator and outbox |
| [`vault/`](src/main/java/com/project/razorpay/vault) | Tokenization endpoint, card records, PAN encryption and token resolution |
| [`operations/`](src/main/java/com/project/razorpay/operations) | Settlement engine, transfer simulator, webhook consumer, retry scheduler and dead-letter handling |
| [`common/`](src/main/java/com/project/razorpay/common) | Money type, auditing, domain enums, exception mapping, idempotency and rate limiting |
| [Runtime configuration](src/main/resources/application.yaml) · [Redis scripts](src/main/resources/redis) | Infrastructure bindings, simulator settings, topic names, worker settings and rate-limiter scripts |

## Business workflows

### From order to capture

```mermaid
sequenceDiagram
    participant M as Merchant client
    participant P as Payment module
    participant A as Method adapter
    participant B as Bank callback simulator
    participant D as PostgreSQL
    M->>P: Create order with amount and receipt
    P->>D: Save order and ORDER_CREATED outbox row
    P-->>M: Order ID
    M->>P: Initiate payment for order ID
    P->>D: Lock order, increment attempts, create payment
    P->>A: Initiate using the stored order amount
    A-->>P: Pending processor reference or immediate failure
    P->>D: Record transition and PAYMENT_CREATED outbox row
    P-->>M: Payment ID and current status
    opt Payment is AUTHORIZING and callback is due
        B->>P: Resolve simulated authorization
        P->>D: Lock payment and check current state
        alt Approved
            P->>A: Capture authorized payment
            P->>D: On success, mark payment CAPTURED and order PAID
        else Declined
            P->>D: Mark payment FAILED with error details
        end
        P->>D: Record PAYMENT_STATUS_CHANGED for publication
    end
```

Order creation checks a supplied receipt within the merchant and can find or create a customer by email. Initiation derives the charge amount from the order. The router selects the adapter for `CARD`, `UPI`, or `NETBANKING`. Card charges resolve a vault token; the other adapters pass method details to their processors. The bank simulator later scans authorizing payments. A callback for a payment that has already left `AUTHORIZING` is ignored. [Payment service](src/main/java/com/project/razorpay/payment/service/impl/PaymentServiceImpl.java) · [Payment state machine](src/main/java/com/project/razorpay/payment/statemachine/PaymentStateMachine.java)

### From captured payment to settlement

The settlement engine scans `ACTIVE` merchants on a **10-second fixed delay** and processes merchants concurrently on virtual threads. Within a merchant transaction it locks the merchant and eligible captured payments, excludes payments linked to a non-failed settlement, and links the selected payments to a new batch. The simulated bank returns a registration reference. A later callback moves the settlement from `PENDING` to `PROCESSED` or `FAILED`.

For a gross **₹100.00** batch, the implementation deducts a **₹2.00 fee** and **₹0.36 GST** to produce a **₹97.64 payout**. It rounds the 2% fee in minor units, then rounds GST at 18% of that fee. Success stamps `settledAt` on the linked payments and emits `SETTLEMENT_PROCESSED`. A failed settlement permits those payments to be selected again. Signup creates a `PENDING_KYC` merchant, so a settlement demonstration requires an existing `ACTIVE` merchant fixture. The public API does not expose KYC activation. [Settlement engine](src/main/java/com/project/razorpay/operations/settlement/SettlementEngine.java) · [Settlement transaction](src/main/java/com/project/razorpay/operations/settlement/SettlementTransactionExecutor.java)

### From domain event to merchant webhook

The consumer reads an event envelope, resolves enabled subscriptions for its merchant and event type, and creates one delivery record per target. A subscription accepts a comma-separated list of types, `ALL`, or a blank list for all events. Operations signs the exact JSON body containing `event` and `payload`, stores that body and signature, and queues the delivery ID in Redis. A worker POSTs the saved body with `X-Razorpay-Signature`. A 2xx response marks the delivery complete. [Kafka consumer](src/main/java/com/project/razorpay/operations/webhook/WebhookKafkaConsumer.java) · [Delivery executor](src/main/java/com/project/razorpay/operations/webhook/WebhookDeliverExecutor.java)

## Database design

The diagram shows the principal entities. Dashed relationships represent UUID references held by the application. Solid relationships below are mapped JPA associations.

```mermaid
erDiagram
    MERCHANT ||--o{ APP_USER : has
    MERCHANT ||--o{ API_KEY : issues
    MERCHANT ||--o{ CUSTOMER : serves
    MERCHANT ||--o{ MERCHANT_WEBHOOK_CONFIG : configures
    MERCHANT ||..o{ ORDER_RECORD : owns
    CUSTOMER o|..o{ ORDER_RECORD : places
    ORDER_RECORD ||--o{ PAYMENT : receives
    PAYMENT ||--o{ PAYMENT_TRANSITION_LOG : records
    VAULT_CARD ||--o{ CARD_TOKEN : backs
    MERCHANT ||..o{ SETTLEMENT : receives
    PAYMENT ||--o{ SETTLEMENT_PAYMENT : contributes
    SETTLEMENT ||--o{ SETTLEMENT_PAYMENT : groups
    SETTLEMENT ||--o{ SETTLEMENT_TRANSITION_LOG : records
```

- **Amounts and history.** `Money` embeds an integer amount and currency. Orders carry notes, expiry and attempt count. Payment and settlement transition logs retain the prior state, event, next state, actor and time. JPA auditing supplies creation and update metadata on entities extending `BaseEntity`.
- **Payout membership.** `SettlementPayment` has a composite key of settlement ID and payment ID. Together with the settlement status and the payment's `settledAt`, this records which batch paid which charge and permits a subsequent attempt after a failed transfer.
- **Messaging records.** `OutboxEvent` tracks publication. `WebhookEvent` tracks delivery to a particular target. `DlqEvent` retains failure information. JSONB stores data such as notes and event payloads. The schema also includes a `Refund` entity and refund transitions; the monolith exposes no refund processing API.

## Security

| Boundary | Behavior |
|---|---|
| Merchant administration | Signup persists an owner with a BCrypt password hash. Login signs a JWT with the user's email, merchant ID, role and a 100-minute lifetime. The JWT filter populates Spring Security and the merchant context for management requests. |
| Payment APIs | HTTP Basic carries the API key ID and secret. The filter checks the enabled key and BCrypt hash using Redis-cached metadata with a database fallback on cache miss. Rotation evicts the cache entry and accepts the previous secret during a 24-hour grace period. |
| Card data | The tokenization DTO validates PAN format and Luhn checksum. Vault encrypts the PAN with a fresh 32-byte AES-GCM data key and encrypts that key with the configured master key. A random token references the card record. The vault retains BIN, last four and expiry for lookup and display. CVV is validated at input and has no field in the vault card record. |
| Webhook authenticity | The merchant receives a generated signing secret at subscription creation. Its stored form is encrypted using the configured encryptor. A recipient can verify the hexadecimal HMAC-SHA256 of the raw request body. The included demo receiver simply acknowledges delivery. |

[Security filter chains](src/main/java/com/project/razorpay/merchant/security/WebSecurityConfig.java) · [Vault implementation](src/main/java/com/project/razorpay/vault/service/impl/VaultServiceImpl.java)

## Engineering and failure handling

| Concern | Implementation and consequence |
|---|---|
| Concurrent attempts | Pessimistic write locks serialize changes to the same order or payment during critical operations. Explicit state-machine tables reject invalid transitions. A capture failure can return the payment to `AUTHORIZED`. |
| Client retries | On `POST`, `PUT`, and `PATCH`, an optional `X-Idempotency-Key` claims a Redis entry for 30 seconds. A successful non-empty response is cached for 24 hours and can be replayed. With a merchant context the key is merchant-scoped. Use a fresh key for each distinct operation because the cache key omits the URL and request body. |
| Database commit versus Kafka send | Domain writes and their outbox entries share a database transaction. A poller sends pending events keyed by merchant ID and records broker acknowledgments. Three recorded send failures mark an outbox entry `FAILED`. A crash between Kafka acknowledgment and the database update can cause redelivery. The poller's in-flight set is local to the JVM. |
| Slow or unavailable webhook targets | A semaphore bounds concurrent deliveries to 50 by default. HTTP calls have a 3-second connect timeout and a 5-second read timeout. Retry delays are 1 minute, 5 minutes, 30 minutes, 2 hours, 8 hours, and 24 hours. A seventh failure marks the delivery `DEAD` and creates a database dead-letter record. A reconciliation job requeues overdue `PENDING` rows. |
| API traffic and errors | The configured token bucket uses Redis Lua and a 200 requests/minute setting per API key. Its rate-limit check fails open on Redis data-access errors. The exception advice maps validation and illegal transitions to 400, missing resources to 404, duplicates to 409, and rate limiting to 429 with `Retry-After`. |
| Controlled failures | The payment and settlement simulators accept `SUCCESS`, `FAILURE`, `NORMAL`, `SLOW`, and `TIMEOUT`. The checked-in configuration selects `SUCCESS`. In `TIMEOUT` mode the simulator withholds the result, leaving the in-flight state visible. |

[Idempotency filter](src/main/java/com/project/razorpay/common/idempotency/IdempotencyFilter.java) · [Outbox poller](src/main/java/com/project/razorpay/payment/outbox/OutboxPoller.java) · [Webhook retry policy](src/main/java/com/project/razorpay/operations/webhook/WebhookDeliveryStateService.java)

## API overview

| Function | Method and path | Authentication |
|---|---|---|
| Register / log in | `POST /v1/auth/signup` · `POST /v1/auth/login` | Public |
| Create / list API keys | `POST /v1/merchants/api-keys` · `GET /v1/merchants/api-keys` | Bearer JWT |
| Rotate API key | `POST /v1/merchants/api-keys/{keyId}/rotate` | Bearer JWT |
| Create / list webhook subscriptions | `POST /v1/merchants/webhooks` · `GET /v1/merchants/webhooks` | Bearer JWT |
| Read / edit / delete a subscription | `GET`, `PUT`, `DELETE /v1/merchants/webhooks/{id}` | Bearer JWT |
| Create order | `POST /v1/orders` | Basic API key |
| Tokenize card | `POST /v1/vault/tokenize` | Basic API key |
| Initiate / capture payment | `POST /v1/payments` · `POST /v1/payments/{paymentId}/capture` | Basic API key |
| Local webhook receiver | `POST /webhook/success` | Public demo endpoint, returns 204 |

For key rotation, `{keyId}` is the API key record's UUID (`id` in the creation response). Basic authentication uses the separate `keyId` string and `keySecret`. The controller also contains revocation logic, but its DELETE mapping uses a literal `/keyId` while expecting a path variable. The table lists the callable key-management operations. [API key controller](src/main/java/com/project/razorpay/merchant/controller/ApiKeyController.java)

## Getting started

### Start the infrastructure and API

Install **JDK 23** and **Docker with Compose v2**. Clone the repository, then run the setup commands from its root. The Maven Wrapper is included.

```sh
git clone https://github.com/chinmayjain571/razorpay-clone-monolithic.git
cd razorpay-clone-monolithic
```

Create a local `.env` in that directory using the template below. Replace the angle-bracket placeholders with your own values. For a new local data volume, select a PostgreSQL user and password. For an existing volume, use the credentials established when it was initialized.

```dotenv
DB_URL=jdbc:postgresql://localhost:5432/razorpayDB
DB_USER=<local-database-user>
DB_PASS=<local-database-password>
REDIS_HOST=localhost
REDIS_PORT=6379
KAFKA_BROKERS=localhost:29092
JWT_SECRET_KEY=<random-signing-text-at-least-32-UTF-8-bytes>
VAULT_MASTER_KEY=<base64-encoded-32-random-bytes>
```

Generate independent values for the two keys. The JWT signer uses the UTF-8 bytes of its setting, while Vault Base64-decodes its setting. Retain the vault key across restarts to read existing encrypted data.

```sh
docker compose -f services.docker-compose.yaml up -d postgres redis kafka
docker compose -f services.docker-compose.yaml ps
```

Compose reads `.env` for container configuration. To supply that file to the host JVM as well, launch Spring Boot with an explicit properties import. In **PowerShell**:

```powershell
$env:SPRING_CONFIG_IMPORT = 'file:./.env[.properties]'
.\mvnw.cmd spring-boot:run
```

In **Bash**:

```bash
export SPRING_CONFIG_IMPORT='file:./.env[.properties]'
bash mvnw spring-boot:run
```

The API listens on `http://localhost:8080` by default. Hibernate updates the local schema at startup. Compose runs PostgreSQL on `5432`, Redis on `6379`, and a single Kafka broker/controller on host port `29092`. Running Compose without a service list also starts RedisInsight on `5540` and Confluent Control Center on `9021`. Named volumes retain infrastructure data. The application itself runs as a JVM process; the Spring Boot Maven plugin can also package it as an executable JAR. [Compose services](services.docker-compose.yaml) · [Maven build](pom.xml)

### Exercise a payment

1. **Create a merchant** with `POST /v1/auth/signup` using `name`, `email`, and `password` (at least eight characters). Send the same email and password to `POST /v1/auth/login`. Use the returned `accessToken` as a bearer credential.
2. **Set up the demo** with two authenticated POSTs. Send `{"environment":"TEST"}` to `/v1/merchants/api-keys`. Send `{"targetUrl":"http://localhost:8080/webhook/success","eventTypes":"PAYMENT_STATUS_CHANGED"}` to `/v1/merchants/webhooks`.
3. **Create a ₹100 order** with Basic authentication using the returned `keyId` and `keySecret`. POST the following body to `/v1/orders`. Choose a new receipt for each new order.

   ```json
   {
     "amount": { "amountUnits": 10000, "currency": "INR" },
     "receipt": "demo-order-001"
   }
   ```

4. **Initiate a UPI attempt** by sending the body below to `POST /v1/payments` with the same Basic credentials. Replace the placeholder with the order response's `id`.

   ```json
   {
     "orderId": "<order-uuid>",
     "method": "UPI",
     "methodDetails": { "vpa": "buyer@example" }
   }
   ```

5. **Observe the outcome.** The initiation response includes a payment ID and the current status. With the default simulator settings, a pending registration advances asynchronously to capture. Follow that payment ID in the application logs or its transition rows in PostgreSQL. The subscribed local receiver acknowledges the status-change webhook. To see an immediate decline, create another order with a new receipt and initiate a payment using `fail@okaxis` as the VPA.

## Testing

The focused tests instantiate the state machines directly. They cover successful capture, illegal payment transitions, successful and failed settlements, and rejection of settlement completion before bank acceptance.

```powershell
.\mvnw.cmd "-Dtest=PaymentStateMachineTest,SettlementStateMachineTest" test
```

The full suite also includes a Spring application-context smoke test. Start the infrastructure and set `SPRING_CONFIG_IMPORT` as above before running `.\mvnw.cmd test`. On Bash, substitute `bash mvnw` for `.\mvnw.cmd`. The [test sources](src/test/java/com/project/razorpay) and the [payment walkthrough](#exercise-a-payment) cover different layers: transition rules in isolation and the running API with its workers.

## Evolution to microservices

The same merchant, payment, vault, and operations boundaries became separately deployable services. For example, the monolith calls Vault in-process during a card charge and can stamp a payment's settlement time inside the settlement transaction. The distributed edition moves those interactions across service APIs and gives each domain its own database. It also adds an API gateway and hosted browser checkout. The monolith remains the reference for following the full lifecycle through one process and one database. [Microservices repository](https://github.com/chinmayjain571/razorpay-clone-microservices)
