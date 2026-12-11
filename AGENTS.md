
# Working on Vertex

- Read `README.md` for setup and operation, and `ARCHITECTURE.md` for data flows, invariants, and design decisions. If `internal-docs/` exists, read `Handoff.md` there for the current checkpoint and `Specification.md` for the client brief. Keep private notes and credentials out of commits.
- Check Git status and the relevant code before editing. Work in small reviewable changes. Explain decisions affecting data, permissions, or failure recovery before implementing them.
- Preserve read-only preview and require explicit `--apply` for Airtable writes. Use Shopify IDs for matching and Airtable IDs for links. Account for partial writes across services.
- Follow PEP 8. Name values by source when both APIs are in scope. Document public contracts and use comments for intent or useful section boundaries. Add focused tests for critical invariants and meaningful regressions. Explain any intentional assertion change.
- The developer runs tests and live commands, generates and applies migrations, and handles staging, commits, and pushes. In a handoff, explain what to understand first, then give one verification step with its expected result. At commit review, give the scoped Git commands and a short commit message.
- Update public docs when setup, behavior, or contracts change. If the private handoff is present, refresh it when handing over changes, receiving verification, or changing a decision. Distinguish implemented, verified, and planned work. Remove superseded status.