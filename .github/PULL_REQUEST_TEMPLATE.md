## What and why

<!-- What does this change, and why? Link the issue it resolves: "Closes #123". -->

## How it was tested

<!-- Tests added or changed, and the commands you ran. For a fix: the test that fails without it. -->

## Checklist

- [ ] `cargo fmt --all --check`
- [ ] `cargo clippy --workspace --all-targets -- -D warnings` (also with `--features pressagio-model/mutations` and `--features chaos` when the change touches those builds)
- [ ] `cargo test --release --workspace` with `PRESSAGIO_TEST_PG` set
- [ ] `cargo test --release -p pressagio-model --features mutations` when a protocol rule changed
- [ ] `(cd sdk/node && npm test)` when the SDK or the Node.js binding changed
- [ ] `pressagio-bench diff --steps 3000` reports 0 mismatches when the Gate, the Edge, `pressagio-sql` or `pressagio-pgwire` changed
- [ ] `docs/SPEC.md`, `docs/PROOFS.md`, `docs/DESIGN-DECISIONS.md` and `docs/COMPATIBILITY.md` are in step with the change
- [ ] Performance claims come with measurements (what, where, before and after)
- [ ] `CHANGELOG.md` updated under "Unreleased" for user-visible changes
- [ ] Commits follow Conventional Commits

By submitting this pull request I confirm that my contribution is licensed under the Apache
License 2.0, as section 5 of the license states.
