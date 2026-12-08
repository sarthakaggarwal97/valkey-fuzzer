### Fixed

- The variants check no longer compares a BUSY reply: with `busy-reply-threshold`
  set and a slow script left running on another connection, whether a command
  replies BUSY or its real reply depends only on whether the script was still on
  the CPU when the command arrived, not on the variant's configuration
  (fuzzer#269).
