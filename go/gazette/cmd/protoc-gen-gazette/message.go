package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/estuary/flow/go/gazette/protosupport/gogoproto"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type valueKind int

const (
	kindScalar valueKind = iota // Including string and bytes.
	kindEnum
	kindMessage
	kindDuration
)

// valueInfo describes a single value of a field: the field itself if
// singular, an element if repeated, or a key or value if a map.
type valueInfo struct {
	kind    valueKind
	desc    protoreflect.FieldDescriptor
	enum    *protogen.Enum
	message *protogen.Message
	cast    string // gogoproto casttype, castkey, or castvalue.
	pointer bool   // Value is held by pointer.
}

type fieldInfo struct {
	*protogen.Field
	goName   string // Domain Go field name.
	embed    bool
	nullable bool
	isMap    bool
	value    valueInfo // Value of a singular or repeated field, or a map value.
	key      valueInfo // Key of a map.
	jsonTag  string
	moreTags string
}

func newValueInfo(field *protogen.Field, cast string, nullable bool) (valueInfo, error) {
	var v = valueInfo{desc: field.Desc, enum: field.Enum, message: field.Message, cast: cast}

	switch field.Desc.Kind() {
	case protoreflect.EnumKind:
		v.kind = kindEnum
	case protoreflect.MessageKind:
		var stdDuration = boolOption(field.Desc.Options(), gogoproto.E_Stdduration, false)

		if field.Message.Desc.FullName() == "google.protobuf.Duration" {
			if !stdDuration {
				return v, fmt.Errorf("field %s: google.protobuf.Duration requires stdduration", field.Desc.Name())
			}
			v.kind = kindDuration
		} else {
			v.kind = kindMessage
		}
		v.pointer = nullable
	case protoreflect.GroupKind:
		return v, fmt.Errorf("field %s: groups are not supported", field.Desc.Name())
	default:
		v.kind = kindScalar
	}
	return v, nil
}

func newFieldInfo(field *protogen.Field) (*fieldInfo, error) {
	var opts = field.Desc.Options()

	for _, ext := range []protoreflect.ExtensionType{gogoproto.E_Customtype, gogoproto.E_Stdtime, gogoproto.E_Wktpointer} {
		if hasOption(opts, ext) {
			return nil, fmt.Errorf("field %s: unsupported option %s", field.Desc.Name(), ext.TypeDescriptor().Name())
		}
	}
	if field.Oneof != nil {
		return nil, fmt.Errorf("field %s: oneofs are not supported", field.Desc.Name())
	}

	var fi = &fieldInfo{
		Field:    field,
		goName:   gogoCamelCase(string(field.Desc.Name())),
		embed:    boolOption(opts, gogoproto.E_Embed, false),
		nullable: boolOption(opts, gogoproto.E_Nullable, true),
		isMap:    field.Desc.IsMap(),
		moreTags: stringOption(opts, gogoproto.E_Moretags),
	}
	if name := stringOption(opts, gogoproto.E_Customname); name != "" {
		fi.goName = name
	}
	if fi.embed {
		// An embedded struct field is named by its type.
		fi.goName = domainIdent(field.Message.Desc, "").GoName
	}

	var err error
	if fi.isMap {
		var key, val = field.Message.Fields[0], field.Message.Fields[1]
		if fi.key, err = newValueInfo(key, stringOption(opts, gogoproto.E_Castkey), false); err != nil {
			return nil, err
		}
		fi.value, err = newValueInfo(val, stringOption(opts, gogoproto.E_Castvalue), fi.nullable)
	} else {
		fi.value, err = newValueInfo(field, stringOption(opts, gogoproto.E_Casttype), fi.nullable)
	}
	if err != nil {
		return nil, err
	}

	// JSON tags follow gogo: non-nullable fields omit `omitempty`,
	// except for repeated scalars where `nullable` has no effect.
	fi.jsonTag = string(field.Desc.Name()) + ",omitempty"
	var repeatedNative = fi.value.kind != kindMessage && fi.value.kind != kindDuration && field.Desc.IsList()
	if !fi.nullable && !repeatedNative {
		fi.jsonTag = string(field.Desc.Name())
	}
	if tag := stringOption(opts, gogoproto.E_Jsontag); tag != "" {
		fi.jsonTag = tag
	}
	return fi, nil
}

func hasOption(opts protoreflect.ProtoMessage, ext protoreflect.ExtensionType) bool {
	return opts.ProtoReflect().Has(ext.TypeDescriptor())
}

func scalarGoType(k protoreflect.Kind) string {
	switch k {
	case protoreflect.BoolKind:
		return "bool"
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return "int32"
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return "uint32"
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return "int64"
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return "uint64"
	case protoreflect.FloatKind:
		return "float32"
	case protoreflect.DoubleKind:
		return "float64"
	case protoreflect.StringKind:
		return "string"
	case protoreflect.BytesKind:
		return "[]byte"
	}
	panic(fmt.Sprintf("not a scalar kind: %s", k))
}

// castIdent resolves a gogoproto cast type, which is either local to the
// generated package or qualified by its Go import path.
func (g *gen) castIdent(cast string) string {
	if i := strings.LastIndexByte(cast, '.'); i >= 0 {
		return g.QualifiedGoIdent(protogen.GoIdent{GoName: cast[i+1:], GoImportPath: protogen.GoImportPath(cast[:i])})
	}
	return cast
}

// domainType is the Go type of a value within a generated struct.
func (g *gen) domainType(v valueInfo) string {
	var t string
	switch v.kind {
	case kindScalar:
		if v.cast != "" {
			t = g.castIdent(v.cast)
		} else {
			t = scalarGoType(v.desc.Kind())
		}
	case kindEnum:
		t = g.QualifiedGoIdent(g.enumIdent(v.enum))
	case kindMessage:
		t = g.QualifiedGoIdent(g.msgIdent(v.message))
	case kindDuration:
		t = g.QualifiedGoIdent(timePkg.Ident("Duration"))
	}
	if v.pointer {
		t = "*" + t
	}
	return t
}

// wireType is the Go type of a value within a protoc-gen-go struct.
func (g *gen) wireType(v valueInfo) string {
	switch v.kind {
	case kindScalar:
		return scalarGoType(v.desc.Kind())
	case kindEnum:
		return g.QualifiedGoIdent(g.wireIdent(v.enum.GoIdent))
	case kindMessage:
		return "*" + g.QualifiedGoIdent(g.wireIdent(v.message.GoIdent))
	default: // kindDuration
		return "*" + g.QualifiedGoIdent(durationpbPkg.Ident("Duration"))
	}
}

func (g *gen) fieldType(fi *fieldInfo) string {
	switch {
	case fi.isMap:
		return "map[" + g.domainType(fi.key) + "]" + g.domainType(fi.value)
	case fi.Desc.IsList():
		return "[]" + g.domainType(fi.value)
	default:
		return g.domainType(fi.value)
	}
}

// protobufTag is the `protobuf` struct tag which gogo generated,
// and which gogo's reflection-based utilities continue to require.
func (g *gen) protobufTag(fi *fieldInfo, v valueInfo, desc protoreflect.FieldDescriptor, cast string) string {
	var wiretype string
	switch desc.Kind() {
	case protoreflect.DoubleKind, protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind:
		wiretype = "fixed64"
	case protoreflect.FloatKind, protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind:
		wiretype = "fixed32"
	case protoreflect.Sint32Kind:
		wiretype = "zigzag32"
	case protoreflect.Sint64Kind:
		wiretype = "zigzag64"
	case protoreflect.StringKind, protoreflect.BytesKind, protoreflect.MessageKind:
		wiretype = "bytes"
	default:
		wiretype = "varint"
	}

	var optrepreq = "opt"
	if desc.Cardinality() == protoreflect.Repeated {
		optrepreq = "rep"
	} else if desc.Cardinality() == protoreflect.Required {
		optrepreq = "req"
	}

	var b strings.Builder
	fmt.Fprintf(&b, "%s,%d,%s", wiretype, desc.Number(), optrepreq)

	if desc.IsPacked() {
		b.WriteString(",packed")
	}
	var name = string(desc.Name())
	b.WriteString(",name=" + name)
	if json := desc.JSONName(); json != name {
		b.WriteString(",json=" + json)
	}
	if desc.Syntax() == protoreflect.Proto3 {
		b.WriteString(",proto3")
	}
	if v.kind == kindEnum {
		var e = v.enum.Desc
		var pkg = string(e.ParentFile().Package())
		b.WriteString(",enum=" + pkg + "." + domainIdent(e, "").GoName)
	}
	if fi != nil && fi.embed {
		b.WriteString(",embedded=" + name)
	}
	if cast != "" {
		b.WriteString(",casttype=" + cast)
	}
	if fi != nil {
		if s := stringOption(fi.Desc.Options(), gogoproto.E_Castkey); s != "" {
			b.WriteString(",castkey=" + s)
		}
		if s := stringOption(fi.Desc.Options(), gogoproto.E_Castvalue); s != "" {
			b.WriteString(",castvalue=" + s)
		}
	}
	if v.kind == kindDuration {
		b.WriteString(",stdduration")
	}
	return strconv.Quote(b.String())
}

func (g *gen) structTags(fi *fieldInfo) string {
	var tag string
	if fi.isMap {
		tag = "protobuf:" + g.protobufTag(fi, valueInfo{}, fi.Desc, "")
	} else {
		tag = "protobuf:" + g.protobufTag(fi, fi.value, fi.Desc, fi.value.cast)
	}
	tag += " json:" + strconv.Quote(fi.jsonTag)

	if fi.isMap {
		// Map casts are carried by the field's castkey and castvalue.
		tag += " protobuf_key:" + g.protobufTag(nil, fi.key, fi.key.desc, "")
		tag += " protobuf_val:" + g.protobufTag(nil, fi.value, fi.value.desc, "")
	}
	if fi.moreTags != "" {
		tag += " " + fi.moreTags
	}
	return "`" + tag + "`"
}

func (g *gen) genMessage(msg *protogen.Message) error {
	var fields []*fieldInfo
	for _, field := range msg.Fields {
		var fi, err = newFieldInfo(field)
		if err != nil {
			return err
		}
		fields = append(fields, fi)
	}
	var ident = g.msgIdent(msg)
	var name = ident.GoName
	var wire = g.QualifiedGoIdent(g.wireIdent(msg.GoIdent))

	g.P(msg.Comments.Leading, "type ", name, " struct {")
	for _, fi := range fields {
		var goName = fi.goName
		if fi.embed {
			goName = ""
		}
		g.P(fi.Comments.Leading, goName, " ", g.fieldType(fi), " ", g.structTags(fi))
	}
	g.P("}")
	g.P()

	g.P("func (m *", name, ") Reset() { *m = ", name, "{} }")
	g.P("func (*", name, ") ProtoMessage() {}")
	if optStringer(g, msg) {
		g.P("func (m *", name, ") String() string { return string(m.AppendCompactText(nil)) }")
	}
	g.P()

	if optGetters(g, msg) {
		g.genGetters(name, fields)
	}

	var sizeName = "Size"
	if optProtosizer(g, msg) {
		sizeName = "ProtoSize"
	}
	var support = func(fn string) string { return g.QualifiedGoIdent(supportPkg.Ident(fn)) }

	g.P("func (m *", name, ") Marshal() ([]byte, error) { return ", support("Marshal"), "(m.ToWire()) }")
	g.P("func (m *", name, ") MarshalTo(dAtA []byte) (int, error) { return ", support("MarshalTo"), "(dAtA, m.ToWire()) }")
	g.P("func (m *", name, ") MarshalToSizedBuffer(dAtA []byte) (int, error) { return ", support("MarshalToSizedBuffer"), "(dAtA, m.ToWire()) }")
	g.P("func (m *", name, ") ", sizeName, "() int { return ", support("Size"), "(m.ToWire()) }")
	g.P("func (m *", name, ") Unmarshal(dAtA []byte) error {")
	g.P("var w ", wire)
	g.P("if err := ", support("Unmarshal"), "(dAtA, &w); err != nil { return err }")
	g.P("m.FromWire(&w)")
	g.P("return nil")
	g.P("}")
	g.P()

	var protoMessage = g.QualifiedGoIdent(protoPkg.Ident("Message"))
	g.P("func (m *", name, ") ToWireMessage() ", protoMessage, " { return m.ToWire() }")
	g.P("func (m *", name, ") FromWireMessage(w ", protoMessage, ") { m.FromWire(w.(*", wire, ")) }")
	g.P()

	g.genToWire(name, wire, fields)
	g.genFromWire(name, wire, fields)
	g.genText(name, fields)

	if optEqual(g, msg) {
		g.genEqual(name, fields)
	}
	return nil
}

func (g *gen) genGetters(name string, fields []*fieldInfo) {
	for _, fi := range fields {
		if fi.embed {
			continue
		}
		var typ = g.fieldType(fi)
		var zero string
		switch {
		case fi.isMap || fi.Desc.IsList() || fi.value.pointer:
			zero = "nil"
		case fi.value.kind == kindMessage:
			zero = typ + "{}"
		case fi.value.kind == kindScalar && fi.Desc.Kind() == protoreflect.StringKind:
			zero = `""`
		case fi.value.kind == kindScalar && fi.Desc.Kind() == protoreflect.BytesKind:
			zero = "nil"
		case fi.value.kind == kindScalar && fi.Desc.Kind() == protoreflect.BoolKind:
			zero = "false"
		default:
			zero = "0"
		}
		g.P("func (m *", name, ") Get", fi.goName, "() ", typ, " {")
		g.P("if m != nil { return m.", fi.goName, " }")
		g.P("return ", zero)
		g.P("}")
		g.P()
	}
}

// toWireExpr converts a domain value expression into a wire value expression.
func (g *gen) toWireExpr(v valueInfo, expr string) string {
	switch v.kind {
	case kindScalar:
		if v.cast != "" {
			return scalarGoType(v.desc.Kind()) + "(" + expr + ")"
		}
		return expr
	case kindEnum:
		return g.wireType(v) + "(" + expr + ")"
	case kindMessage:
		return expr + ".ToWire()"
	default: // kindDuration
		if v.pointer {
			return g.QualifiedGoIdent(supportPkg.Ident("DurationPtrToWire")) + "(" + expr + ")"
		}
		return g.QualifiedGoIdent(durationpbPkg.Ident("New")) + "(" + expr + ")"
	}
}

// fromWireStmt assigns wire value expression `expr` into domain lvalue `dst`.
// `dst` must be addressable unless `addressable` is false.
func (g *gen) fromWireStmt(v valueInfo, expr, dst string, addressable bool) {
	switch v.kind {
	case kindScalar:
		if v.cast != "" {
			g.P(dst, " = ", g.castIdent(v.cast), "(", expr, ")")
		} else {
			g.P(dst, " = ", expr)
		}
	case kindEnum:
		g.P(dst, " = ", g.QualifiedGoIdent(g.enumIdent(v.enum)), "(", expr, ")")
	case kindMessage:
		var typ = g.QualifiedGoIdent(g.msgIdent(v.message))
		if v.pointer {
			g.P("if ", expr, " != nil {")
			g.P("var tmp = new(", typ, ")")
			g.P("tmp.FromWire(", expr, ")")
			g.P(dst, " = tmp")
			g.P("}")
		} else if addressable {
			g.P(dst, ".FromWire(", expr, ")")
		} else {
			g.P("var tmp ", typ)
			g.P("tmp.FromWire(", expr, ")")
			g.P(dst, " = tmp")
		}
	default: // kindDuration
		if v.pointer {
			g.P(dst, " = ", g.QualifiedGoIdent(supportPkg.Ident("DurationPtrFromWire")), "(", expr, ")")
		} else {
			g.P(dst, " = ", expr, ".AsDuration()")
		}
	}
}

// aliasable is true if domain and wire representations of a repeated value
// share a Go type.
func aliasable(v valueInfo) bool {
	return v.kind == kindScalar && v.cast == ""
}

func (g *gen) genToWire(name, wire string, fields []*fieldInfo) {
	g.P("// ToWire maps ", name, " into its canonical protobuf message.")
	g.P("func (m *", name, ") ToWire() *", wire, " {")
	g.P("if m == nil { return nil }")
	g.P("var w = new(", wire, ")")

	for _, fi := range fields {
		var src, dst = "m." + fi.goName, "w." + fi.GoName

		switch {
		case fi.isMap:
			g.P("if ", src, " != nil {")
			g.P(dst, " = make(map[", g.wireType(fi.key), "]", g.wireType(fi.value), ", len(", src, "))")
			g.P("for k, v := range ", src, " {")
			g.P(dst, "[", g.toWireExpr(fi.key, "k"), "] = ", g.toWireExpr(fi.value, "v"))
			g.P("}")
			g.P("}")
		case fi.Desc.IsList() && aliasable(fi.value):
			g.P(dst, " = ", src)
		case fi.Desc.IsList():
			g.P("if ", src, " != nil {")
			g.P(dst, " = make([]", g.wireType(fi.value), ", len(", src, "))")
			g.P("for i := range ", src, " {")
			g.P(dst, "[i] = ", g.toWireExpr(fi.value, src+"[i]"))
			g.P("}")
			g.P("}")
		default:
			g.P(dst, " = ", g.toWireExpr(fi.value, src))
		}
	}
	g.P("return w")
	g.P("}")
	g.P()
}

func (g *gen) genFromWire(name, wire string, fields []*fieldInfo) {
	g.P("// FromWire maps a canonical protobuf message into ", name, ".")
	g.P("func (m *", name, ") FromWire(w *", wire, ") {")
	g.P("*m = ", name, "{}")
	g.P("if w == nil { return }")

	for _, fi := range fields {
		var src, dst = "w." + fi.GoName, "m." + fi.goName

		switch {
		case fi.isMap:
			g.P("if ", src, " != nil {")
			g.P(dst, " = make(", g.fieldType(fi), ", len(", src, "))")
			g.P("for k, v := range ", src, " {")
			g.P("var key ", g.domainType(fi.key))
			g.fromWireStmt(fi.key, "k", "key", true)
			g.fromWireStmt(fi.value, "v", dst+"[key]", false)
			g.P("}")
			g.P("}")
		case fi.Desc.IsList() && aliasable(fi.value):
			g.P(dst, " = ", src)
		case fi.Desc.IsList():
			g.P("if ", src, " != nil {")
			g.P(dst, " = make(", g.fieldType(fi), ", len(", src, "))")
			g.P("for i, v := range ", src, " {")
			g.fromWireStmt(fi.value, "v", dst+"[i]", true)
			g.P("}")
			g.P("}")
		default:
			g.fromWireStmt(fi.value, src, dst, true)
		}
	}
	g.P("}")
	g.P()
}
