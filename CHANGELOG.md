# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0](https://github.com/bddkit/bddkit-etcd/compare/v0.5.2...v0.6.0) - 2026-12-25

### Fixed

- *(txn)* [**breaking**] take a slot value byte for byte in a transaction

## [0.5.2](https://github.com/bddkit/bddkit-etcd/compare/v0.5.1...v0.5.2) - 2026-12-20

### Added

- *(steps)* mark the negative assertion steps

### Fixed

- *(deps)* update crates with RustSec advisories or yanked versions

### Other

- *(deps)* bump bddkit-crate-json to 0.2
- check dependencies with cargo deny

## [0.5.1](https://github.com/bddkit/bddkit-etcd/compare/v0.5.0...v0.5.1) - 2026-11-26

### Other

- *(examples)* write config paths relative to the config's folder ([#45](https://github.com/bddkit/bddkit-etcd/pull/45))
