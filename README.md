# TicketScale v3

A Bengaluru-focused fictional ticket booking platform with a real concurrency-control design. Movies, comedy shows and concerts are simulated; no actual event inventory, money or personal information is collected.

## Run on your Mac

Install and start Docker Desktop (Apple Silicon version for an M-series Mac). Open Terminal in the extracted `TicketScale-v3` directory:

```bash
docker compose up --build -d
open http://localhost:8080
```

First build downloads Maven/npm dependencies and container images; internet access is required. Stop any earlier TicketScale server occupying port 8080. If services are still starting, use `docker compose ps` and `docker compose logs -f api1 api2 web` to diagnose. Stop with `docker compose down` (data retained). `docker compose down -v` deletes the demo database and Kafka history, so use it only when you intentionally want a clean reset.

- Booking app: http://localhost:8080
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3001 (admin / `local-grafana-change-me`, unless changed in `.env`)

## Technology stack

Java 21, Spring Boot, Spring Security/JWT, Spring JDBC, Flyway, React, TypeScript, Vite, Tailwind CSS, PostgreSQL, Redis, Apache Kafka, Docker Compose, Nginx, Prometheus, Grafana, GitHub Actions. AWS deployment instructions included; AWS resources are not provisioned.

## Architecture

Nginx routes traffic to two identical Spring Boot instances. PostgreSQL owns all reservations; each event's row is locked while availability and reservations change, including expiry. Redis enforces a shared per-guest booking request limit. A signed JWT identifies a guest for hold ownership (no registration or real account). Booking transactions write an outbox record in the same transaction. A scheduled publisher sends records to Kafka, and an idempotent consumer writes the engineering dashboard's activity projection. Kafka is asynchronous, not the authority for seat inventory. See `docs/architecture.md`.

## Test on the running local app

```bash
python3 scripts/integration_test.py --attempts 1000 --workers 100
```

The test reserves one seat for multiple simulated customers, checks JWT ownership, idempotency, payment-decline and cancellation flows, verifies exactly one winning hold and confirms it, then checks Kafka projection. This deliberately changes demo inventory. Results depend on your computer and containers. Do not claim benchmark numbers before running the test. CI configuration performs a shorter integration run.

## Verification status

Version 3 is a new source implementation, not a repackaged native-Java prototype. Maven, npm registry access, and Docker were unavailable in the build environment, so the Java/TypeScript dependency builds, broker startup and end-to-end integration tests have **not yet been executed**. The included local and CI workflows are the verification route. Version 2 benchmark results do not apply to this version.

## Scope

Local development topology uses two application replicas and one PostgreSQL, Redis and Kafka node, so it is not a highly available production deployment. Rate limiting is per guest session, not a comprehensive abuse-prevention system. Payment is simulation only. AWS deployment guidance is in `docs/aws.md`.

## Account authentication (v3.1)
See [Authentication upgrade](docs/authentication.md) for registration, login, refresh, booking history, administrator provisioning and the new smoke test.
