package flow

import (
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	gogoproto "github.com/gogo/protobuf/proto"
)

// Flow messages are gogo-generated, and embed Gazette messages which are not.
// Gogo's reflection (its text format, and jsonpb) resolves enums by name
// through its own registry, so Gazette enums are registered here.
func init() {
	gogoproto.RegisterEnum("protocol.Status", pb.Status_name, pb.Status_value)
	gogoproto.RegisterEnum("protocol.CompressionCodec", pb.CompressionCodec_name, pb.CompressionCodec_value)
	gogoproto.RegisterEnum("protocol.JournalSpec_Flag", pb.JournalSpec_Flag_name, pb.JournalSpec_Flag_value)
	gogoproto.RegisterEnum("protocol.JournalSpec_Suspend_Level", pb.JournalSpec_Suspend_Level_name, pb.JournalSpec_Suspend_Level_value)
	gogoproto.RegisterEnum("protocol.AppendRequest_Suspend", pb.AppendRequest_Suspend_name, pb.AppendRequest_Suspend_value)
	gogoproto.RegisterEnum("consumer.Status", pc.Status_name, pc.Status_value)
	gogoproto.RegisterEnum("consumer.ReplicaStatus_Code", pc.ReplicaStatus_Code_name, pc.ReplicaStatus_Code_value)
}
