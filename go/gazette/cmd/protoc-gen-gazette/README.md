# protoc-gen-gazette

A protoc plugin that generates Go message types with the shape gogo/protobuf
produced: plain structs that honor `gogoproto` annotations (`nullable`,
`embed`, `casttype`, `castkey`, `castvalue`, `stdduration`, `moretags`,
`customname`, `jsontag`, `equal`, `goproto_getters`, `goproto_stringer`,
`protosizer`).

It replaces `protoc-gen-gogo` without changing the Go API of generated types.
Struct declarations, including struct tags, are identical to gogo's output.

## How it fits together

For each `.proto`, two files are generated:

- `<pkg>/<name>.pb.go` (this plugin): domain structs, enums, and gRPC stubs.
  It contains no encoding logic.
- `<pkg>/wire/<name>.pb.go` (`protoc-gen-go`): canonical messages. They own
  the descriptor registration and the encoding.

Each domain message has `ToWire()` and `FromWire()` methods that map to and
from its wire message. They implement gogo's method set on top of that
mapping: `Marshal`, `MarshalTo`, `MarshalToSizedBuffer`, `ProtoSize`/`Size`,
`Unmarshal`, `String`, and `Equal`. Gogo-generated messages, such as Flow's,
can therefore embed domain messages.

`ToWireMessage()` and `FromWireMessage()` do the same mapping through
`proto.Message`, and satisfy `protosupport.WireMapper`. Callers that handle
any message use them: JSON and text encodings
(`protosupport.MarshalJSON`, `MarshalText`), gazctl, and the HTTP/JSON
gateway's marshaler (`mainboilerplate.GatewayJSON`).

The [`protosupport`](../../protosupport) package holds runtime support. It also
replaces gRPC's `proto` codec with one that encodes any message that has
`Marshal`/`Unmarshal` methods through those methods.

`protosupport/gogoproto` contains canonical bindings of `gogoproto/gogo.proto`.
The plugin reads annotations through them, and the `wire` packages import
them. Neither depends on the gogo/protobuf module.

## Non-obvious details

- `String()` reproduces gogo's `proto.CompactTextString` byte-for-byte,
  including its trailing space. Logs and snapshots don't change.
- Non-nullable message fields are always encoded, even when empty, as gogo
  did. Map entries are encoded in sorted key order (`Deterministic: true`).
  Gogo used map iteration order, and omitted empty `bytes` map values.
- `Unmarshal` replaces the receiver's contents. Gogo's generated `Unmarshal`
  merged into it instead.
- Canonical encoding rejects invalid UTF-8 in proto3 `string` fields. Gogo
  didn't.
- JSON is protojson of the wire message. It matches gogo's jsonpb, except
  that a nil `bytes` field is `""` rather than `null`.
- Gogo's reflection (its text format and jsonpb, which Flow uses) needs
  domain enums in gogo's registry. Flow registers them in
  `go/protocols/flow/gazette_enums.go`.
- Unsupported, with a generation error: oneofs, `customtype`, `stdtime`, and
  `google.protobuf.Duration` without `stdduration`.

`TestCorpus` snapshots the binary encoding, `String`, and JSON of a corpus of
messages from every generated package. When it was created, its encodings and
`String` outputs matched gogo's (map entry order aside).
