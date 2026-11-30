mod flow_build {
    include!("build.rs");
    pub fn compile() { main() }
}
fn main() {
    flow_build::compile();
    // Downstream crates consume the archive. The cxxbridge staging tree
    // contains symlinks pointing back into this action's temporary sandbox.
    let staging = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap()).join("cxxbridge");
    std::fs::remove_dir_all(staging).unwrap();
}
