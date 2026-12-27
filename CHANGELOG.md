# Changelog

All notable changes to `arrow-iceberg` are documented in this file.

## v1.0.9

- Release v1.0.9: verify metadata existence in share before publishing shared catalog state (2026-12-27)

## v1.0.8

- Release v1.0.8: retract tentative transaction metadata before show on concurrent purge, add purge protection to handle_commit_view, and allow dropping missing views (2026-12-27)

## v1.0.7

- Release v1.0.7: expire/clear stale purge markers, close remaining commit/transaction/view purge races, and protect missing table/view root directories (2026-12-27)

## v1.0.6

- Release v1.0.6: preserve temporarily missing catalog entries across save_state and coordinate purges via shared CatalogState (2026-12-26)

## v1.0.5

- Release v1.0.5: close purge races on register/commit/shared_state and harden install (2026-12-26)

## v1.0.3

- Release v1.0.3: fix Opus 5.6 v1.0.2 re-review findings (2026-12-26)

## v1.0.2

- Release v1.0.2: pin internal arrow-cr deps (~> 1.0.2) and fix Opus 5.6 review findings (2026-12-26)

## v1.0.1

- Release v1.0.1: audit fixes, GC safety (Arrow.keep_alive), format/lake hardening (2026-12-26)

## v1.0.0

- Pin internal *-cr dependencies to ~> 1.0.0 for v1.0.0 release (2026-12-24)
