fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    // The async command dispatcher exceeds MSVC's 1 MiB main stack in debug builds.
    if std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
        println!("cargo:rustc-link-arg-bin=kindling=/STACK:8388608");
    }
}
