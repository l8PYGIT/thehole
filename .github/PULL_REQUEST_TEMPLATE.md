## Summary

Briefly describe what changed and why.

## Related Issue

- Closes #

## Changes

- 

## Verification

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --workspace --all-targets -- -D warnings`
- [ ] `cargo test --workspace --all-targets`
- [ ] `(cd packaging/reality && go test ./... && go vet ./...)` (if REALITY worker changed)
- [ ] Preserved 0 steady-state heap allocations on relay hot path and zero-leak cancellation
