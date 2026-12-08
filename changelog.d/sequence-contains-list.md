### Fixed

- `valkey.action.commands`: a command's `expect.contains` now takes a list or a mapping, an item the array reply
  must hold, compared as canonical JSON. The walk's proposed test of valkey-search#1778 expected an FT.HYBRID
  reply to carry a document's fields, and validation refused the list
  (`expect.contains must be a string or an integer or a number or a boolean, got list`), declining the merge.
