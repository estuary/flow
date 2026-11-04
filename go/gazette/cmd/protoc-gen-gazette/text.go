package main

import (
	"strconv"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// genText generates AppendCompactText, which reproduces the output of gogo's
// proto.CompactTextString so that String() is unchanged for messages.
//
// Gogo's text format writes fields in struct order. It skips nil pointers,
// nil or empty slices, and zero-valued proto3 scalars. It always writes
// non-nullable messages. Every field value is followed by a space.
func (g *gen) genText(name string, fields []*fieldInfo) {
	g.P("// AppendCompactText appends the compact text encoding of ", name, " to `b`.")
	g.P("func (m *", name, ") AppendCompactText(b []byte) []byte {")

	for _, fi := range fields {
		var label = strconv.Quote(string(fi.Desc.Name()) + ":")
		var src = "m." + fi.goName

		switch {
		case fi.isMap:
			g.P("for _, k := range ", g.QualifiedGoIdent(supportPkg.Ident("SortedKeys")), "(", src, ") {")
			g.P("var v = ", src, "[k]")
			g.P("b = append(b, ", label, "...)")
			g.P(`b = append(b, "<key:"...)`)
			g.textValue(fi.key, "k")
			g.P("b = append(b, ' ')")
			if fi.value.pointer {
				g.P("if v != nil {")
			}
			g.P(`b = append(b, "value:"...)`)
			g.textValue(fi.value, "v")
			g.P("b = append(b, ' ')")
			if fi.value.pointer {
				g.P("}")
			}
			g.P(`b = append(b, "> "...)`)
			g.P("}")

		case fi.Desc.IsList():
			g.P("for i := range ", src, " {")
			g.P("b = append(b, ", label, "...)")
			if fi.value.pointer {
				g.P("if ", src, "[i] == nil {")
				g.P(`b = append(b, "<nil> "...)`)
				g.P("continue")
				g.P("}")
			}
			g.textValue(fi.value, src+"[i]")
			g.P("b = append(b, ' ')")
			g.P("}")

		default:
			var cond string
			switch {
			case fi.value.pointer:
				cond = src + " != nil"
			case fi.value.kind == kindMessage:
				cond = "" // Non-nullable messages are always written.
			case fi.value.kind == kindScalar && fi.Desc.Kind() == protoreflect.BytesKind:
				cond = "len(" + src + ") != 0"
			case fi.value.kind == kindScalar && fi.Desc.Kind() == protoreflect.StringKind:
				cond = src + ` != ""`
			case fi.value.kind == kindScalar && fi.Desc.Kind() == protoreflect.BoolKind:
				cond = src
			default:
				cond = src + " != 0"
			}
			if cond != "" {
				g.P("if ", cond, " {")
			}
			g.P("b = append(b, ", label, "...)")
			g.textValue(fi.value, src)
			g.P("b = append(b, ' ')")
			if cond != "" {
				g.P("}")
			}
		}
	}
	g.P("return b")
	g.P("}")
	g.P()
}

// textValue appends the text encoding of value expression `expr` to `b`.
func (g *gen) textValue(v valueInfo, expr string) {
	var support = func(fn string) string { return g.QualifiedGoIdent(supportPkg.Ident(fn)) }
	var strconvFn = func(fn string) string {
		return g.QualifiedGoIdent(protogen.GoIdent{GoName: fn, GoImportPath: strconvPkg})
	}

	switch v.kind {
	case kindEnum:
		var names = g.QualifiedGoIdent(g.enumIdent(v.enum)) + "_name"
		g.P("if s, ok := ", names, "[int32(", expr, ")]; ok {")
		g.P("b = append(b, s...)")
		g.P("} else {")
		g.P("b = ", strconvFn("AppendInt"), "(b, int64(", expr, "), 10)")
		g.P("}")
	case kindMessage:
		g.P("b = append(", expr, ".AppendCompactText(append(b, '<')), '>')")
	case kindDuration:
		if v.pointer {
			expr = "*" + expr
		}
		g.P("b = ", support("AppendTextDuration"), "(b, ", expr, ")")
	default:
		switch v.desc.Kind() {
		case protoreflect.StringKind, protoreflect.BytesKind:
			g.P("b = ", support("AppendTextString"), "(b, string(", expr, "))")
		case protoreflect.BoolKind:
			g.P("b = ", strconvFn("AppendBool"), "(b, bool(", expr, "))")
		case protoreflect.FloatKind:
			g.P("b = ", support("AppendTextFloat"), "(b, float64(", expr, "), 32)")
		case protoreflect.DoubleKind:
			g.P("b = ", support("AppendTextFloat"), "(b, float64(", expr, "), 64)")
		case protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
			g.P("b = ", strconvFn("AppendUint"), "(b, uint64(", expr, "), 10)")
		default:
			g.P("b = ", strconvFn("AppendInt"), "(b, int64(", expr, "), 10)")
		}
	}
}

// genEqual generates an Equal method matching gogo's `equal` option.
func (g *gen) genEqual(name string, fields []*fieldInfo) {
	g.P("func (this *", name, ") Equal(that interface{}) bool {")
	g.P("if that == nil { return this == nil }")
	g.P("that1, ok := that.(*", name, ")")
	g.P("if !ok {")
	g.P("that2, ok := that.(", name, ")")
	g.P("if !ok { return false }")
	g.P("that1 = &that2")
	g.P("}")
	g.P("if that1 == nil { return this == nil } else if this == nil { return false }")

	for _, fi := range fields {
		var a, b = "this." + fi.goName, "that1." + fi.goName

		switch {
		case fi.isMap:
			g.P("if len(", a, ") != len(", b, ") { return false }")
			g.P("for k, va := range ", a, " {")
			g.P("vb, ok := ", b, "[k]")
			g.P("if !ok { return false }")
			g.equalValue(fi.value, "va", "vb")
			g.P("}")
		case fi.Desc.IsList():
			g.P("if len(", a, ") != len(", b, ") { return false }")
			g.P("for i := range ", a, " {")
			g.equalValue(fi.value, a+"[i]", b+"[i]")
			g.P("}")
		default:
			g.equalValue(fi.value, a, b)
		}
	}
	g.P("return true")
	g.P("}")
	g.P()
}

func (g *gen) equalValue(v valueInfo, a, b string) {
	switch {
	case v.kind == kindMessage && v.pointer:
		g.P("if !", a, ".Equal(", b, ") { return false }")
	case v.kind == kindMessage:
		g.P("if !", a, ".Equal(&", b, ") { return false }")
	case v.kind == kindDuration && v.pointer:
		g.P("if (", a, " == nil) != (", b, " == nil) || (", a, " != nil && *", a, " != *", b, ") { return false }")
	case v.kind == kindScalar && v.desc.Kind() == protoreflect.BytesKind:
		g.P("if !", g.QualifiedGoIdent(bytesPkg.Ident("Equal")), "(", a, ", ", b, ") { return false }")
	default:
		g.P("if ", a, " != ", b, " { return false }")
	}
}

func (g *gen) genEnum(enum *protogen.Enum) {
	var name = g.enumIdent(enum).GoName

	// Values are prefixed by the enclosing message, or the enum if top-level.
	var prefix = name + "_"
	if parent, ok := enum.Desc.Parent().(protoreflect.MessageDescriptor); ok {
		prefix = domainIdent(parent, "").GoName + "_"
	}

	g.P(enum.Comments.Leading, "type ", name, " int32")
	g.P()
	g.P("const (")
	for _, v := range enum.Values {
		g.P(v.Comments.Leading, prefix, v.Desc.Name(), " ", name, " = ", v.Desc.Number())
	}
	g.P(")")
	g.P()

	g.P("var ", name, "_name = map[int32]string{")
	var seen = make(map[protoreflect.EnumNumber]bool)
	for _, v := range enum.Values {
		if !seen[v.Desc.Number()] {
			seen[v.Desc.Number()] = true
			g.P(v.Desc.Number(), ": ", strconv.Quote(string(v.Desc.Name())), ",")
		}
	}
	g.P("}")
	g.P()
	g.P("var ", name, "_value = map[string]int32{")
	for _, v := range enum.Values {
		g.P(strconv.Quote(string(v.Desc.Name())), ": ", v.Desc.Number(), ",")
	}
	g.P("}")
	g.P()
	g.P("func (x ", name, ") String() string {")
	g.P("if s, ok := ", name, "_name[int32(x)]; ok { return s }")
	g.P("return ", g.QualifiedGoIdent(strconvPkg.Ident("Itoa")), "(int(x))")
	g.P("}")
	g.P()
}
