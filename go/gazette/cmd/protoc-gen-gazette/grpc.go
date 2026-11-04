package main

import (
	"strconv"

	"google.golang.org/protobuf/compiler/protogen"
)

// genService generates gRPC client and server bindings over domain messages,
// matching the API of gogo's `plugins=grpc`.
func (g *gen) genService(svc *protogen.Service) {
	var svcName = svc.GoName
	var fullName = string(svc.Desc.FullName())
	var descVar = "_" + svcName + "_serviceDesc"
	var clientName, serverName = svcName + "Client", svcName + "Server"
	var clientImpl = lowerFirst(svcName) + "Client"

	var ctx = g.QualifiedGoIdent(contextPkg.Ident("Context"))
	var grpcIdent = func(name string) string { return g.QualifiedGoIdent(grpcPkg.Ident(name)) }
	var msg = func(m *protogen.Message) string { return "*" + g.QualifiedGoIdent(g.msgIdent(m)) }
	var newMsg = func(m *protogen.Message) string { return "new(" + g.QualifiedGoIdent(g.msgIdent(m)) + ")" }

	// Index of each streaming method within the ServiceDesc's Streams.
	var streamIndex = make(map[*protogen.Method]int)
	for _, method := range svc.Methods {
		if method.Desc.IsStreamingClient() || method.Desc.IsStreamingServer() {
			streamIndex[method] = len(streamIndex)
		}
	}

	// Client.
	g.P("// ", clientName, " is the client API for ", svcName, " service.")
	g.P("type ", clientName, " interface {")
	for _, method := range svc.Methods {
		g.P(method.Comments.Leading, g.clientSignature(svc, method))
	}
	g.P("}")
	g.P()
	g.P("type ", clientImpl, " struct { cc *", grpcIdent("ClientConn"), " }")
	g.P()
	g.P("func New", clientName, "(cc *", grpcIdent("ClientConn"), ") ", clientName, " {")
	g.P("return &", clientImpl, "{cc}")
	g.P("}")
	g.P()

	for _, method := range svc.Methods {
		var path = "/" + fullName + "/" + string(method.Desc.Name())
		var streamType = svcName + "_" + method.GoName + "Client"
		var streamImpl = lowerFirst(svcName) + method.GoName + "Client"
		var cs, ss = method.Desc.IsStreamingClient(), method.Desc.IsStreamingServer()

		g.P("func (c *", clientImpl, ") ", g.clientSignature(svc, method), " {")
		if !cs && !ss {
			g.P("out := ", newMsg(method.Output))
			g.P("err := c.cc.Invoke(ctx, ", strconv.Quote(path), ", in, out, opts...)")
			g.P("if err != nil { return nil, err }")
			g.P("return out, nil")
			g.P("}")
			g.P()
			continue
		}
		g.P("stream, err := c.cc.NewStream(ctx, &", descVar, ".Streams[", streamIndex[method], "], ", strconv.Quote(path), ", opts...)")
		g.P("if err != nil { return nil, err }")
		g.P("x := &", streamImpl, "{stream}")
		if !cs {
			g.P("if err := x.ClientStream.SendMsg(in); err != nil { return nil, err }")
			g.P("if err := x.ClientStream.CloseSend(); err != nil { return nil, err }")
		}
		g.P("return x, nil")
		g.P("}")
		g.P()

		g.P("type ", streamType, " interface {")
		if cs {
			g.P("Send(", msg(method.Input), ") error")
		}
		if ss {
			g.P("Recv() (", msg(method.Output), ", error)")
		} else {
			g.P("CloseAndRecv() (", msg(method.Output), ", error)")
		}
		g.P(grpcIdent("ClientStream"))
		g.P("}")
		g.P()
		g.P("type ", streamImpl, " struct { ", grpcIdent("ClientStream"), " }")
		g.P()
		if cs {
			g.P("func (x *", streamImpl, ") Send(m ", msg(method.Input), ") error { return x.ClientStream.SendMsg(m) }")
			g.P()
		}
		if ss {
			g.P("func (x *", streamImpl, ") Recv() (", msg(method.Output), ", error) {")
		} else {
			g.P("func (x *", streamImpl, ") CloseAndRecv() (", msg(method.Output), ", error) {")
			g.P("if err := x.ClientStream.CloseSend(); err != nil { return nil, err }")
		}
		g.P("m := ", newMsg(method.Output))
		g.P("if err := x.ClientStream.RecvMsg(m); err != nil { return nil, err }")
		g.P("return m, nil")
		g.P("}")
		g.P()
	}

	// Server.
	g.P("// ", serverName, " is the server API for ", svcName, " service.")
	g.P("type ", serverName, " interface {")
	for _, method := range svc.Methods {
		g.P(method.Comments.Leading, g.serverSignature(svc, method))
	}
	g.P("}")
	g.P()
	g.P("// Unimplemented", serverName, " can be embedded to have forward compatible implementations.")
	g.P("type Unimplemented", serverName, " struct {}")
	g.P()
	for _, method := range svc.Methods {
		g.P("func (*Unimplemented", serverName, ") ", g.serverSignature(svc, method), " {")
		var errExpr = g.QualifiedGoIdent(statusPkg.Ident("Errorf")) + "(" +
			g.QualifiedGoIdent(codesPkg.Ident("Unimplemented")) + ", " +
			strconv.Quote("method "+method.GoName+" not implemented") + ")"
		if method.Desc.IsStreamingClient() || method.Desc.IsStreamingServer() {
			g.P("return ", errExpr)
		} else {
			g.P("return nil, ", errExpr)
		}
		g.P("}")
	}
	g.P()
	g.P("func Register", serverName, "(s *", grpcIdent("Server"), ", srv ", serverName, ") {")
	g.P("s.RegisterService(&", descVar, ", srv)")
	g.P("}")
	g.P()

	for _, method := range svc.Methods {
		var path = "/" + fullName + "/" + string(method.Desc.Name())
		var handler = "_" + svcName + "_" + method.GoName + "_Handler"
		var streamType = svcName + "_" + method.GoName + "Server"
		var streamImpl = lowerFirst(svcName) + method.GoName + "Server"
		var cs, ss = method.Desc.IsStreamingClient(), method.Desc.IsStreamingServer()

		if !cs && !ss {
			g.P("func ", handler, "(srv interface{}, ctx ", ctx, ", dec func(interface{}) error, interceptor ", grpcIdent("UnaryServerInterceptor"), ") (interface{}, error) {")
			g.P("in := ", newMsg(method.Input))
			g.P("if err := dec(in); err != nil { return nil, err }")
			g.P("if interceptor == nil { return srv.(", serverName, ").", method.GoName, "(ctx, in) }")
			g.P("info := &", grpcIdent("UnaryServerInfo"), "{Server: srv, FullMethod: ", strconv.Quote(path), "}")
			g.P("handler := func(ctx ", ctx, ", req interface{}) (interface{}, error) {")
			g.P("return srv.(", serverName, ").", method.GoName, "(ctx, req.(", msg(method.Input), "))")
			g.P("}")
			g.P("return interceptor(ctx, in, info, handler)")
			g.P("}")
			g.P()
			continue
		}

		g.P("func ", handler, "(srv interface{}, stream ", grpcIdent("ServerStream"), ") error {")
		if !cs {
			g.P("m := ", newMsg(method.Input))
			g.P("if err := stream.RecvMsg(m); err != nil { return err }")
			g.P("return srv.(", serverName, ").", method.GoName, "(m, &", streamImpl, "{stream})")
		} else {
			g.P("return srv.(", serverName, ").", method.GoName, "(&", streamImpl, "{stream})")
		}
		g.P("}")
		g.P()

		g.P("type ", streamType, " interface {")
		if ss {
			g.P("Send(", msg(method.Output), ") error")
		} else {
			g.P("SendAndClose(", msg(method.Output), ") error")
		}
		if cs {
			g.P("Recv() (", msg(method.Input), ", error)")
		}
		g.P(grpcIdent("ServerStream"))
		g.P("}")
		g.P()
		g.P("type ", streamImpl, " struct { ", grpcIdent("ServerStream"), " }")
		g.P()
		if ss {
			g.P("func (x *", streamImpl, ") Send(m ", msg(method.Output), ") error { return x.ServerStream.SendMsg(m) }")
		} else {
			g.P("func (x *", streamImpl, ") SendAndClose(m ", msg(method.Output), ") error { return x.ServerStream.SendMsg(m) }")
		}
		g.P()
		if cs {
			g.P("func (x *", streamImpl, ") Recv() (", msg(method.Input), ", error) {")
			g.P("m := ", newMsg(method.Input))
			g.P("if err := x.ServerStream.RecvMsg(m); err != nil { return nil, err }")
			g.P("return m, nil")
			g.P("}")
			g.P()
		}
	}

	g.P("var ", descVar, " = ", grpcIdent("ServiceDesc"), "{")
	g.P("ServiceName: ", strconv.Quote(fullName), ",")
	g.P("HandlerType: (*", serverName, ")(nil),")
	g.P("Methods: []", grpcIdent("MethodDesc"), "{")
	for _, method := range svc.Methods {
		if method.Desc.IsStreamingClient() || method.Desc.IsStreamingServer() {
			continue
		}
		g.P("{ MethodName: ", strconv.Quote(string(method.Desc.Name())), ", Handler: _", svcName, "_", method.GoName, "_Handler },")
	}
	g.P("},")
	g.P("Streams: []", grpcIdent("StreamDesc"), "{")
	for _, method := range svc.Methods {
		var cs, ss = method.Desc.IsStreamingClient(), method.Desc.IsStreamingServer()
		if !cs && !ss {
			continue
		}
		g.P("{")
		g.P("StreamName: ", strconv.Quote(string(method.Desc.Name())), ",")
		g.P("Handler: _", svcName, "_", method.GoName, "_Handler,")
		if ss {
			g.P("ServerStreams: true,")
		}
		if cs {
			g.P("ClientStreams: true,")
		}
		g.P("},")
	}
	g.P("},")
	g.P("Metadata: ", strconv.Quote(g.file.Desc.Path()), ",")
	g.P("}")
	g.P()
}

func (g *gen) clientSignature(svc *protogen.Service, method *protogen.Method) string {
	var ctx = g.QualifiedGoIdent(contextPkg.Ident("Context"))
	var opts = "opts ..." + g.QualifiedGoIdent(grpcPkg.Ident("CallOption"))
	var cs, ss = method.Desc.IsStreamingClient(), method.Desc.IsStreamingServer()
	var in = "*" + g.QualifiedGoIdent(g.msgIdent(method.Input))

	var sig = method.GoName + "(ctx " + ctx + ", "
	if !cs {
		sig += "in " + in + ", "
	}
	sig += opts + ") ("
	if cs || ss {
		sig += svc.GoName + "_" + method.GoName + "Client"
	} else {
		sig += "*" + g.QualifiedGoIdent(g.msgIdent(method.Output))
	}
	return sig + ", error)"
}

func (g *gen) serverSignature(svc *protogen.Service, method *protogen.Method) string {
	var cs, ss = method.Desc.IsStreamingClient(), method.Desc.IsStreamingServer()
	var stream = svc.GoName + "_" + method.GoName + "Server"
	var in = "*" + g.QualifiedGoIdent(g.msgIdent(method.Input))

	switch {
	case !cs && !ss:
		return method.GoName + "(" + g.QualifiedGoIdent(contextPkg.Ident("Context")) + ", " + in +
			") (*" + g.QualifiedGoIdent(g.msgIdent(method.Output)) + ", error)"
	case !cs:
		return method.GoName + "(" + in + ", " + stream + ") error"
	default:
		return method.GoName + "(" + stream + ") error"
	}
}

func lowerFirst(s string) string {
	if s == "" {
		return s
	}
	return string(s[0]|0x20) + s[1:]
}
