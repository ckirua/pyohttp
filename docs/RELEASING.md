# Releasing pyohttp

Releases are produced only by the tag-triggered GitHub Actions workflow. Do not
build or upload release distributions from a workstation.

## One-time trusted publisher setup

Configure the `pyohttp` project on PyPI with a GitHub Actions trusted publisher
using exactly these values:

| PyPI field | Value |
| --- | --- |
| PyPI project | `pyohttp` |
| GitHub owner | `ckirua` |
| GitHub repository | `pyohttp` |
| Workflow name | `release.yml` |
| Environment name | `pypi` |

Create the `pypi` environment in the GitHub repository. The release job must use
that environment and `id-token: write`; no PyPI API token or password belongs in
GitHub secrets. For a first release, configure the same values as a pending
trusted publisher on PyPI before pushing the tag.
Protect `v*` with a GitHub tag ruleset that blocks force-updates and deletion.
Protect `main` with the required CI checks used by the release process.

## Prepare a release

1. Choose a semantic version without a leading `v`, for example `0.1.0`.
2. Set that exact version in both `pyproject.toml` and `Cargo.toml`.
3. Move the release notes from `Unreleased` to a dated `CHANGELOG.md` heading.
4. Open a pull request and require the complete CI run to pass on the release
   commit.
5. Merge the release commit to `main`, then check the versions from that commit:

```console
VERSION=0.1.0
python3.14 - "$VERSION" <<'PY'
import sys
import tomllib
from pathlib import Path

expected = sys.argv[1]
for filename in ("pyproject.toml", "Cargo.toml"):
    with Path(filename).open("rb") as file:
        actual = tomllib.load(file)["project" if filename == "pyproject.toml" else "package"]["version"]
    if actual != expected:
        raise SystemExit(f"{filename}: expected {expected}, found {actual}")
print(f"release versions match: {expected}")
PY
```

The release tag must be `vX.Y.Z`, where `X.Y.Z` exactly matches both files.
Create one annotated tag on the verified release commit and push only that tag:

```console
git tag -a "v$VERSION" -m "pyohttp $VERSION"
git push origin "v$VERSION"
```

Do not reuse or move a release tag.

## Automated release contract

A pushed `vX.Y.Z` tag starts `.github/workflows/release.yml`. The workflow
rejects a tag that does not match both package versions, builds with the lock
file, and produces only the standard feature set; the opt-in `diagnostics`
feature is not included.

The release contains an sdist and CPython 3.14 wheels for:

- Linux x86_64 and aarch64, with an explicit `manylinux_2_17` policy;
- macOS x86_64 and arm64;
- Windows x64.

Wheel builds use maturin's PyPI compatibility check. The sdist and every wheel
are inspected before publication. The workflow stages a draft GitHub release,
publishes the inspected bundle to PyPI through the `pypi` environment's trusted
publisher, and only then makes the GitHub release public.

After the workflow succeeds, verify that PyPI and the GitHub release show one
sdist and all five wheels, and that the filenames identify CPython 3.14 and the
expected platforms. On a supported clean environment, install the published
wheel and run the loopback quick start from `README.md`.

If the workflow fails before publication, fix the cause and rerun the failed
workflow for the unchanged tag when safe. If any artifact has been published,
do not replace it or retag the commit; prepare a new patch release.