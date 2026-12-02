### Fixed

- `crash_cause` names an abort by the first stack frame past the delivery machinery (`pthread_kill`, `raise`,
  `abort`, `__assert_fail`) instead of the machinery itself. Every SIGABRT used to be
  `crashed by signal: 6 in pthread_kill`, one failure signature for unrelated bugs, so a batch, the minimizer
  and the walk's issues folded them together (fuzzer-walk #87 collected six different merges).
