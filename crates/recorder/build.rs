fn main() {
    println!("cargo:rerun-if-changed=src/env.cpp");
    println!("cargo:rerun-if-env-changed=ROCKSDB_INCLUDE_DIR");

    let mut build = cc::Build::new();
    if let Some(include) = std::env::var_os("ROCKSDB_INCLUDE_DIR") {
        build.include(include);
    }
    build
        .cpp(true)
        .std("c++20")
        .flag_if_supported("-Wno-unused-parameter")
        .file("src/env.cpp")
        .compile("recorder_env");
}
