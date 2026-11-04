package mainboilerplate

import (
	"encoding/json"
	"fmt"
	"io"
	"reflect"

	"github.com/estuary/flow/go/gazette/protosupport"
	protoV1 "github.com/golang/protobuf/proto"
	"github.com/grpc-ecosystem/grpc-gateway/runtime"
	"google.golang.org/protobuf/encoding/protojson"
)

// NewGatewayMux returns a grpc-gateway ServeMux which serves JSON
// through NewGatewayJSON.
func NewGatewayMux() *runtime.ServeMux {
	return runtime.NewServeMux(
		runtime.WithMarshalerOption(runtime.MIMEWildcard, NewGatewayJSON()),
		runtime.WithProtoErrorHandler(runtime.DefaultHTTPProtoErrorHandler),
	)
}

// NewGatewayJSON returns a GatewayJSON which emits default values,
// and ignores unknown fields.
func NewGatewayJSON() *GatewayJSON {
	return &GatewayJSON{
		MarshalOptions:   protojson.MarshalOptions{EmitUnpopulated: true},
		UnmarshalOptions: protojson.UnmarshalOptions{DiscardUnknown: true},
	}
}

// GatewayJSON is a grpc-gateway runtime.Marshaler of canonical protobuf JSON.
//
// Gazette messages are mapped into their wire messages, which are encoded.
// Other messages, such as the gateway's errors, are encoded directly.
// The gateway wraps streamed messages in a map, which is encoded as an
// object of its encoded values.
type GatewayJSON struct {
	MarshalOptions   protojson.MarshalOptions
	UnmarshalOptions protojson.UnmarshalOptions
}

var _ runtime.Marshaler = &GatewayJSON{}
var _ runtime.Delimited = &GatewayJSON{}

func (*GatewayJSON) ContentType() string { return "application/json" }

// Delimiter separates the messages of a stream.
func (*GatewayJSON) Delimiter() []byte { return []byte("\n") }

func (j *GatewayJSON) Marshal(v interface{}) ([]byte, error) {
	// Check WireMapper first: generated messages also implement protoV1.Message.
	switch m := v.(type) {
	case protosupport.WireMapper:
		return protosupport.MarshalJSON(j.MarshalOptions, m)
	case protoV1.Message:
		return j.MarshalOptions.Marshal(protoV1.MessageV2(m))
	}

	var rv = reflect.ValueOf(v)
	if rv.Kind() != reflect.Map || rv.Type().Key().Kind() != reflect.String {
		return json.Marshal(v)
	}
	var obj = make(map[string]json.RawMessage, rv.Len())
	for it := rv.MapRange(); it.Next(); {
		var b, err = j.Marshal(it.Value().Interface())
		if err != nil {
			return nil, fmt.Errorf("marshaling %q: %w", it.Key().String(), err)
		}
		obj[it.Key().String()] = b
	}
	return json.Marshal(obj)
}

func (j *GatewayJSON) Unmarshal(data []byte, v interface{}) error {
	switch m := v.(type) {
	case protosupport.WireMapper:
		return protosupport.UnmarshalJSON(j.UnmarshalOptions, data, m)
	case protoV1.Message:
		return j.UnmarshalOptions.Unmarshal(data, protoV1.MessageV2(m))
	}
	return json.Unmarshal(data, v)
}

func (j *GatewayJSON) NewDecoder(r io.Reader) runtime.Decoder {
	var d = json.NewDecoder(r)
	return runtime.DecoderFunc(func(v interface{}) error {
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil {
			return err
		}
		return j.Unmarshal(raw, v)
	})
}

func (j *GatewayJSON) NewEncoder(w io.Writer) runtime.Encoder {
	return runtime.EncoderFunc(func(v interface{}) error {
		var b, err = j.Marshal(v)
		if err != nil {
			return err
		}
		_, err = w.Write(b)
		return err
	})
}
