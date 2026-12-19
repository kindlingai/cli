fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    // Async dispatcher overflows MSVC's 1 MiB debug main stack.
    if std::env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
        println!("cargo:rustc-link-arg-bin=kindling=/STACK:8388608");
    }
}
