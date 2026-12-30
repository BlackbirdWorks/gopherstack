---
layout: home

hero:
  name: Gopherstack
  text: Local multi-cloud emulator
  tagline: 260+ AWS, Azure, GCP, and OCI services in one Go binary. In-memory by default, LocalStack-compatible.
  actions:
    - theme: brand
      text: Get Started
      link: /guide/quickstart
    - theme: alt
      text: Service Index
      link: /services/
    - theme: alt
      text: Migrate from LocalStack
      link: /guide/migration
    - theme: alt
      text: View on GitHub
      link: https://github.com/BlackbirdWorks/gopherstack

features:
  - title: One process
    details: All services run in one Go binary with in-memory state. No database or JVM.
  - title: Cross-service wiring
    details: DynamoDB Streams to Lambda, SNS to SQS, EventBridge Scheduler and Pipes, Step Functions, CloudFormation.
  - title: LocalStack mode
    details: "--localstack-compat also listens on 4566, reads LOCALSTACK_* variables, and serves /_localstack/* and /_aws/*."
  - title: Dashboard
    details: Built-in web UI at /dashboard. A desktop build is published as gopherstack-desktop.
  - title: Chaos and IAM
    details: Inject faults through /_gopherstack/chaos. Enable IAM policy evaluation with --enforce-iam.
  - title: Testcontainers
    details: Ready-to-use modules for Go, Python, and Node start the published image for integration tests.
---

<SiteStats />

## Start in 30 seconds

```bash
docker run --rm -p 8000:8000 ghcr.io/blackbirdworks/gopherstack:latest

export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1

aws --endpoint-url http://localhost:8000 s3 mb s3://my-bucket
aws --endpoint-url http://localhost:8000 dynamodb list-tables
```

- Any credentials and region work — the CLI only needs them to sign requests.
- AWS CLI v2.13+ also honours `AWS_ENDPOINT_URL=http://localhost:8000` when no service-specific `AWS_ENDPOINT_URL_*` variable overrides it.
- Dashboard: `http://localhost:8000/dashboard`
- Health check: `http://localhost:8000/_gopherstack/health`

See [Quickstart](/guide/quickstart) for `go install`, release binaries, and SDK setup.

## Switching from LocalStack

1. Point clients at `http://localhost:8000`, or pass `--localstack-compat` to also listen on `4566`.
2. Swap the image to `ghcr.io/blackbirdworks/gopherstack:latest` (`SERVICES` is optional and only restricts enabled services).
3. Keep your init hooks in `/etc/localstack/init/{boot,start,ready,shutdown}.d` and `/_localstack/chaos/*` calls.

Details: [Migrating from LocalStack](/guide/migration).

## Explore the docs

| Area | Where to go |
| --- | --- |
| Run & configure | [Quickstart](/guide/quickstart) · [Docker & Compose](/guide/docker) · [Configuration](/guide/configuration) |
| Browse coverage | [Service Index](/services/) · [Limitations & Parity Gaps](/limitations) |
| Build & test | [Examples](/examples/) · [Testcontainers](/guide/testcontainers) · [Chaos Testing](/guide/chaos) |
| Go deeper | [Architecture](/architecture/) · [Engine Modes](/guide/engines) · [Performance](/guide/performance) |
