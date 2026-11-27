# Contributing to Sluice

## Local Setup

Follow [Run locally](README.md#run-locally) for service startup and dependency installation.

## Checks Before Submitting a PR

- Run linting and syntax checks:
  ```bash
  npm run lint
  ```
- Run fast unit tests (no Docker required):
  ```bash
  npm run test:unit
  ```
- Run the full suite including Kafka/Redis/Postgres integration tests:
  ```bash
  npm test
  ```
