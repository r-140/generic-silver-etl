---
name: resilience-orchestrator
description: Typed transient/fatal error hierarchy, retry decorators, and Orchestrator terminal reporting.
---

# Error Classification, Transient Retries & Orchestrator Reporting

- Every `EtlError` exposes `isTransient: Boolean`.
- `RetryingLoadDecorator` and `RetryingOrchestratorDecorator` retry ONLY when `err.isTransient == true` using exponential backoff + jitter. Fatal errors abort on attempt #1.
- `DatasetEtlUseCase` attempts one terminal outcome notification (`notifySuccess` or `notifyFailure`) to `OrchestratorPort`; the decorator can retry delivery.
