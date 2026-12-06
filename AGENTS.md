## Project description
Lakelet is a data lake query engine built on DataFusion.

## Coding rules
* Code's comments, commit message, pull request must use English.
* If config items are modified, please note that the `@docs/` needs to be updated.
* Keep the PR descriptions as concise as possible.
* After change the code, don't commit it by yourself, unless user required it.
* When writing `/docs`, avoid making users aware of the database inner implementation details.
* Before changing anything visual in `web/` or `docs/`, read [DESIGN.md](./DESIGN.md) and follow the design language it describes.

## Agent plan mode
The language of the proposed plan should match the language of the user's question.

## Writing test cases
* When writing unit tests, first check if a similar test case already exists; if so, simply expand its scope to avoid unnecessary redundancy.
* If UT cases already covered some functions, there is no need to write redundant integration tests.

## Checklist before pull request
Agents should finish below checklist before pull request.

Pass format check:
```bash
cargo fmt --all -- --check
```

Pass clippy check:
```bash
cargo clippy --all-targets --all-features -- -D warnings
```

Pass tests:
```bash
cargo test --all-targets --all-features --verbose
```

When `web/` is changed, pass the web UI typecheck too:
```bash
pnpm -C web typecheck
```
