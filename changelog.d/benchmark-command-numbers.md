### Fixed

- `valkey.workload.benchmark`: the `command` now takes numbers as well as strings, sent as text, as a tool
  run's `args` already did. The walk's proposed test of valkey-search#1029 loaded with an HSET whose field
  value was an integer, and validation refused the list
  (`command[5] must be a string, got int`), declining the merge.
