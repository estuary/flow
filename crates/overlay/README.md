# overlay

Seals, opens and merges **encrypted overlays**: encrypted parts of task log
entries, which merge into an entry's plaintext once decrypted. The module docs
of `src/lib.rs` specify the format and the merge.

`go/overlay` opens the same format in Go. `testdata/` holds vectors which every
implementation is tested against, whatever its language.
