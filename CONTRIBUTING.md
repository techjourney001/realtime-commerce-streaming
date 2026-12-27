# Contributing

1. Create a branch: `feature/…`, `fix/…`, `docs/…` or `chore/…`.
2. Run the checks. They need Python 3.11 and Java 17, or use Docker as described in the README:
   ```bash
   pip install -r requirements.txt ruff==0.17.8
   ruff check .
   pytest
   ```
3. Open a pull request. CI runs lint, the contract check and all tests, then kills the Spark, Kafka and Redpanda containers and verifies every event.
4. Merge when every check is green. `main` always works.

A change to an event contract is a new file (`contracts/events_v3.json`), never an edit of a published version.

## Diagrams

The diagrams in the README are PNG files, so they load quickly. To change one, edit its `.mmd` source in `docs/diagrams/` and export it again:

```bash
npx -p @mermaid-js/mermaid-cli mmdc -i docs/diagrams/architecture.mmd -o docs/diagrams/architecture.png -s 2
```
