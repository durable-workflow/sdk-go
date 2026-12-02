# Changelog

All notable changes to the Durable Workflow Go SDK are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Module `github.com/durable-workflow/sdk-go` as a pre-release prototype,
  supporting Go 1.26 and 1.27.
- Package `avro`: a hand-written, standard-library Avro `Value` codec with
  single-object framing. It reproduces the shared golden vectors and rejects
  the shared malformed frames byte for byte, and maps Go values to and from
  `Value` (see `docs/design/avro-value-mapping.md`). Nil `[]byte` values and
  `time.Duration` are refused until a cross-SDK rule is agreed.
