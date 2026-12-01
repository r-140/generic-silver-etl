---
name: scala-documentation
description: Rules for public Scala APIs, Scaladoc, and English project documentation.
---

# Scaladoc and project documentation

- Write in English. Document public ports, application use cases, and domain invariants. Add API comments where callers need behavior beyond what the name and signature convey.
- Open with a complete sentence that describes the contract. State preconditions, returned values, expected failure cases, important side effects, and resource ownership where they matter.
- Add `@param`, `@tparam`, `@return`, or `@throws` when the tag supplies information the signature does not. Describe typed failures as return values. Avoid duplicating a port's contract on an adapter unless the adapter has additional constraints.
- Explain why a private implementation needs a non-obvious ordering or lifecycle step. Keep routine operations readable in code.
- Use the README for architecture, prerequisites, setup, environment variables, expected output, and troubleshooting. Test examples against the actual entry point and distinguish shipped behavior from planned work.
- Run `sbt doc` after API documentation changes. Validate file links, documented commands, and dashboard metric names against the checked-in project.
