# Engineering instructions

- Keep application code on Scala 3 and the build/runtime on Java 17 with Spark 4. Keep Spark's official Scala 2.13 artifacts behind infrastructure ports.
- Preserve the dependency direction. Domain owns types and ports, application owns orchestration, infrastructure owns I/O, and bootstrap owns wiring.
- Prefer case classes and enums for closed models, Either for expected errors, and Using for resource management. Use a strategy or decorator where behavior already varies through a port.
- Use the checklist below before handing off changes. Open only the relevant guidance before editing a module.

| Change | Read |
| --- | --- |
| Scala 3, dependency injection, design patterns | [.claude/skills/scala3-hexagonal/SKILL.md](.claude/skills/scala3-hexagonal/SKILL.md) |
| Spark processing and Silver state | [.claude/skills/spark-silver-delta/SKILL.md](.claude/skills/spark-silver-delta/SKILL.md) |
| Load DAG, JDBC, database merge | [.claude/skills/target-db-loading/SKILL.md](.claude/skills/target-db-loading/SKILL.md) |
| Retry policy and callbacks | [.claude/skills/resilience-orchestrator/SKILL.md](.claude/skills/resilience-orchestrator/SKILL.md) |
| Logging, metrics, Grafana | [.claude/skills/observability-telemetry/SKILL.md](.claude/skills/observability-telemetry/SKILL.md) |
| Scaladoc or user-facing docs | [.claude/skills/scala-documentation/SKILL.md](.claude/skills/scala-documentation/SKILL.md) |

## Completion checklist

- Check the normal entry point and preserve existing behavior at the ports.
- For I/O and lifecycle changes, check safe logging, failure handling, cleanup, and metric semantics.
- Document changed public contracts in Scaladoc and update the English README for changed setup, configuration, commands, or expected output.
- Run `sbt clean test doc`. For changes to the demo, validate Compose and check the first batch and rerun. Report any checks you could not run.
