# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Focused loopback examples for pooled batches, incremental response streaming,
  and WebSocket text, binary, ping, metadata, and close handling.
- Reproducible local HTTP benchmark results and methodology.

## [0.1.0] - 2026-07-27

### Added

- Initial alpha release for Python 3.14.
- Asynchronous HTTP and HTTPS compatibility calls, rich requests and responses,
  incremental response streaming, persistent clients, and connection pools.
- Verified TLS with native or explicit trust, HTTP/2 negotiation, explicit HTTP
  and HTTPS proxying, opt-in cookie jars, and buffered multipart bodies.
- WebSocket clients for `ws` and verified `wss`, including explicit proxy,
  cookie, subprotocol, ping, and close handling.
- Public typing declarations and deterministic loopback examples, integration
  fixtures, and benchmark tooling.