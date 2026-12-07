### Fixed

- A probe server that exits with `Unused Module Configuration: <name>` (a module config no loaded module
  consumes) is a rejected startup configuration (`SKIP`), not an `ERROR`. A compared sequence probing a
  build whose module does not know the option, or probing it without the module at all, errored with
  "does not start with {...}", and six valkey-search walk merges dropped every test on it.
