## Summary

<!-- Explain the problem and the user-visible behavior of this change. -->

## Test plan

<!-- List the exact local commands or scenarios you ran. -->

## Related issue

<!-- Use "Closes #123" when applicable. -->

## Checklist

- [ ] The change is focused and contains no generated build, environment, cache,
      certificate, or benchmark artifacts.
- [ ] New or changed observable behavior has test coverage using deterministic,
      loopback-safe fixtures.
- [ ] Rust checks and the relevant Python integration tests pass locally.
- [ ] Public APIs are reflected in `pyohttp/_pyohttp.pyi` and `README.md`.
- [ ] Notable user-facing changes are recorded under `Unreleased` in
      `docs/CHANGELOG.md`.
- [ ] I have not included credentials, private keys, personal data, or other
      secrets.
- [ ] Version changes, if any, match in `pyproject.toml` and `Cargo.toml`.
