//! On Linux a library that is unloaded while threads that used it live on leaves their thread
//! exit handlers pointing at nothing, and Node.js unloads an add-on with the last worker that
//! loaded it: so it stays.

fn main() {
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        println!("cargo:rustc-cdylib-link-arg=-Wl,-z,nodelete");
    }
    println!("cargo:rerun-if-changed=build.rs");
}
