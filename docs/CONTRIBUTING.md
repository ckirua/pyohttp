# Contributing to pyohttp

Thank you for contributing. By participating, you agree to follow the
[Code of Conduct](CODE_OF_CONDUCT.md). Report vulnerabilities through the
private process in [SECURITY.md](SECURITY.md), not through a public issue.

## Development setup

Source development requires Python 3.14 or newer, Rust with Cargo, and a native
build toolchain. The TLS integration fixtures also require `openssl` on `PATH`.

From a checkout, create and activate a virtual environment, then install the
editable package and all development fixtures:

```console
python3.14 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

On Windows, activate the environment with `.venv\Scripts\activate` instead.
After changing Rust code, rebuild the extension in the active environment:

```console
python -m maturin develop --release --locked
```

## Tests

Run the Rust dependency check and the loopback integration suite:

```console
cargo check --locked
python -m unittest discover -s tests -v
```

Run one fixture while iterating, for example:

```console
python -m unittest discover -s tests -p 'test_websocket.py' -v
```

Tests must be deterministic and self-contained. Bind network fixtures to
loopback and do not depend on public services, shared credentials, or timing
assumptions.

## Changes and pull requests

Before opening a pull request:

- explain the user-visible behavior and the reason for the change;
- add or update a test when the observable contract changes;
- keep `pyohttp/_pyohttp.pyi` and README API documentation aligned with public APIs;
- update `CHANGELOG.md` for a notable user-facing change;
- run the focused checks above and record the commands in the pull request;
- keep generated build, environment, cache, certificate, and benchmark output
  out of the commit.

Keep pull requests focused. Compatibility or security-sensitive changes should
describe the relevant failure modes and boundaries.