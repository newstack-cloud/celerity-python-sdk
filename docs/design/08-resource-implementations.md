# Phase 8: Resource Client Implementations (Overview)

## Objective

Implement the full cloud-agnostic resource client abstractions with cloud-specific implementations, following the same architecture as the Node SDK's resource packages. Each resource is detailed in its own design document.

## Sub-phases

Each resource is implemented independently in its own design doc:

| Doc | Resource | Provider(s) | Python Library |
|-----|----------|-------------|----------------|
| [08a](08a-resource-cache.md) | Cache (Redis/Valkey) | Redis standalone + cluster (all targets) | `redis[hiredis]` |
| [08b](08b-resource-datastore.md) | Datastore (NoSQL) | DynamoDB (AWS) | `aioboto3` |
| [08c](08c-resource-bucket.md) | Bucket (Object Storage) | S3 (AWS) | `aioboto3` |
| [08d](08d-resource-queue.md) | Queue (Message Queue) | SQS (AWS), Redis Streams (local) | `aioboto3`, `redis` |
| [08e](08e-resource-topic.md) | Topic (Pub/Sub) | SNS (AWS), Redis Pub/Sub (local) | `aioboto3`, `redis` |
| [08f](08f-resource-sql-database.md) | SQL Database | PostgreSQL, MySQL | `sqlalchemy[asyncio]`, `asyncpg`, `aiomysql` |

Additionally, shared infrastructure is implemented first:

| Doc | Component | Description |
|-----|-----------|-------------|
| [08-shared](08-resource-shared.md) | Shared infrastructure | Resource links, config resolution, provider detection, common layer patterns, DI token conventions |

## Dependencies

- Phase 4 (handler infrastructure, bootstrap) -- resource layers integrate into the handler pipeline
- Phase 3 (DI container) -- factory registration and injection
- Phase 1 (types) -- shared types

## Implementation Order

Recommended order based on complexity and dependencies:

1. **Shared infrastructure** (08-shared) -- resource links, config resolution, provider detection
2. **Cache** (08a) -- most complex, Redis cluster mode, IAM auth, all data structures
3. **Datastore** (08b) -- DynamoDB with query expressions, batch operations
4. **Bucket** (08c) -- S3 with streaming, presigned URLs
5. **Queue** (08d) -- SQS + Redis Streams (local), batch send
6. **Topic** (08e) -- SNS + Redis Pub/Sub (local), batch publish
7. **SQL Database** (08f) -- SQLAlchemy Core, connection pool presets, credential resolution

## Shared Architecture

All resource packages follow the same structural pattern. See [08-shared](08-resource-shared.md) for details on:

- Two-level client pattern (Client -> Resource handle)
- Factory function convention
- DI token + decorator + helper convention
- Resource Layer pattern
- Resource links resolution from the Celerity CLI-generated resource links file
- Provider selection from `CELERITY_PLATFORM`
- Connection presets for functions vs runtime deploy targets

## Docker Infrastructure

Integration tests use Docker Compose with three services:

```yaml
services:
  valkey:
    image: valkey/valkey:8-alpine
    ports: ["6399:6379"]
    # Used by: cache, queue (Redis), topic (Redis)

  localstack:
    image: localstack/localstack:4.4
    ports: ["4566:4566"]
    environment:
      SERVICES: ssm,secretsmanager,s3,sqs,sns,dynamodb
    # Used by: bucket (S3), queue (SQS), topic (SNS), datastore (DynamoDB)

  postgres:
    image: postgres:17-alpine
    ports: ["5499:5432"]
    environment:
      POSTGRES_USER: celerity_test
      POSTGRES_PASSWORD: celerity_test
      POSTGRES_DB: celerity_test
    # Used by: sql-database
```

## Test Hierarchy

Every resource package follows the same test file structure (matching the Node SDK):

| Test File | Type | What It Tests |
|-----------|------|---------------|
| `test_{resource}_types.py` | Unit | Error classes, option/result dataclasses |
| `test_{resource}_decorators.py` | Unit | DI parameter decorators, token factories |
| `test_{resource}_helpers.py` | Unit | Convenience resolver functions |
| `test_{resource}_layer.py` | Unit | Resource layer: registration, default tokens, idempotent init |
| `test_{resource}_provider.py` | Unit | Provider implementation: mock underlying client, all operations, error wrapping |
| `test_{resource}_integration.py` | Integration | Real operations against Docker services |

Tests are split:
- **Unit tests** (`./scripts/run-tests.sh unit`) -- no Docker, mock all external clients
- **Integration tests** (`./scripts/run-tests.sh integration`) -- require Docker Compose, use real services
