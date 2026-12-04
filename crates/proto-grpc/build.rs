#[cfg(feature = "generate")]
fn main() {
    let b = proto_build::Boilerplate::create();

    // Generating gRPC stubs for Flow also brings in Gazette protobufs,
    // and generates their stubs.
    let proto_build = b.resolve_flow_targets();

    tonic_prost_build::configure()
        .out_dir(&b.src_dir)
        .build_client(true)
        .build_server(true)
        .client_mod_attribute("capture", "#[cfg(feature = \"capture_client\")]")
        .client_mod_attribute("connector", "#[cfg(feature = \"connector_client\")]")
        .client_mod_attribute("consumer", "#[cfg(feature = \"consumer_client\")]")
        .client_mod_attribute("derive", "#[cfg(feature = \"derive_client\")]")
        .client_mod_attribute("disk", "#[cfg(feature = \"disk_client\")]")
        .client_mod_attribute("flow", "#[cfg(feature = \"flow_client\")]")
        .client_mod_attribute("materialize", "#[cfg(feature = \"materialize_client\")]")
        .client_mod_attribute("protocol", "#[cfg(feature = \"broker_client\")]")
        .client_mod_attribute("runtime", "#[cfg(feature = \"runtime_client\")]")
        .client_mod_attribute("sandbox", "#[cfg(feature = \"sandbox_client\")]")
        .client_mod_attribute("shuffle", "#[cfg(feature = \"shuffle_client\")]")
        .extern_path(".capture", "::proto_flow::capture")
        .extern_path(".connector", "::proto_flow::connector")
        .extern_path(".consumer", "::proto_gazette::consumer")
        .extern_path(".derive", "::proto_flow::derive")
        .extern_path(".disk", "::proto_flow::disk")
        .extern_path(".flow", "::proto_flow::flow")
        .extern_path(".materialize", "::proto_flow::materialize")
        .extern_path(".ops", "::proto_flow::ops")
        .extern_path(".protocol", "::proto_gazette::broker")
        .extern_path(".recoverylog", "::proto_gazette::recoverylog")
        .extern_path(".runtime", "::proto_flow::runtime")
        .extern_path(".sandbox", "::proto_flow::sandbox")
        .extern_path(".shuffle", "::proto_flow::shuffle")
        .server_mod_attribute("capture", "#[cfg(feature = \"capture_server\")]")
        .server_mod_attribute("connector", "#[cfg(feature = \"connector_server\")]")
        .server_mod_attribute("consumer", "#[cfg(feature = \"consumer_server\")]")
        .server_mod_attribute("derive", "#[cfg(feature = \"derive_server\")]")
        .server_mod_attribute("disk", "#[cfg(feature = \"disk_server\")]")
        .server_mod_attribute("flow", "#[cfg(feature = \"flow_server\")]")
        .server_mod_attribute("materialize", "#[cfg(feature = \"materialize_server\")]")
        .server_mod_attribute("protocol", "#[cfg(feature = \"broker_server\")]")
        .server_mod_attribute("runtime", "#[cfg(feature = \"runtime_server\")]")
        .server_mod_attribute("sandbox", "#[cfg(feature = \"sandbox_server\")]")
        .server_mod_attribute("shuffle", "#[cfg(feature = \"shuffle_server\")]")
        .compile_protos(&proto_build, &b.proto_include())
        .expect("tonic build failed");
}

#[cfg(not(feature = "generate"))]
fn main() {}
