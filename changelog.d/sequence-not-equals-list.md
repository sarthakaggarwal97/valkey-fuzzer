### Fixed

- `valkey.action.commands`: a command's `expect.not_equals` now takes a list or a mapping, compared as canonical
  JSON, as `equals` already did. The walk's proposed test of valkey-search#1766 expected a capped cursor reply to
  no longer be the full page of ids, and validation refused the list
  (`expect.not_equals must be a string or an integer or a number or a boolean, got list`), declining the merge.
