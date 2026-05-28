// Locates libstratum at link time. Honors STRATUM_LIB_DIR; otherwise probes
// ../../code/build relative to the crate.

use std::env;
use std::path::PathBuf;

fn main() {
    let lib_dir = env::var("STRATUM_LIB_DIR").map(PathBuf::from).unwrap_or_else(|_| {
        let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        manifest.join("..").join("..").join("code").join("build")
    });
    println!("cargo:rustc-link-search=native={}", lib_dir.display());
    println!("cargo:rustc-link-lib=dylib=stratum");
    println!("cargo:rerun-if-env-changed=STRATUM_LIB_DIR");
}
