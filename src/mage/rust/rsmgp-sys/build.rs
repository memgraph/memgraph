use std::env;
use std::fs;
use std::path::PathBuf;

fn main() {
    // Bind against memgraph's own C API header rather than a vendored copy, so
    // the bindings cannot drift from the API the modules are loaded into.
    // src/mage/rust/rsmgp-sys -> repository root.
    let mg_procedure_path = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap())
        .join("../../../../include/mg_procedure.h")
        .canonicalize()
        .expect("include/mg_procedure.h not found relative to the crate");
    let mg_procedure_path = mg_procedure_path.to_str().expect("non-UTF-8 header path");

    println!("cargo:rerun-if-changed={}", mg_procedure_path);

    let bindings = bindgen::Builder::default()
        .header(mg_procedure_path)
        .blocklist_function("mgp_*")
        .rustified_enum("mgp_error")
        .rustified_enum("mgp_value_type")
        .parse_callbacks(Box::new(bindgen::CargoCallbacks::new()))
        .generate()
        .expect("Unable to generate bindings")
        .to_string();

    let mut bindings_string = "#[cfg(test)] use mockall::automock;\n".to_owned();
    bindings_string.push_str("#[cfg_attr(test, automock)]\npub(crate) mod ffi {\nuse super::*;\n");
    bindings_string.push_str(
        &bindgen::Builder::default()
            .header(mg_procedure_path)
            .blocklist_type(".*")
            .parse_callbacks(Box::new(bindgen::CargoCallbacks::new()))
            .generate()
            .expect("Unable to generate bindings")
            .to_string(),
    );
    bindings_string.push_str("}\n");
    bindings_string.push_str(&bindings);

    let out_path = PathBuf::from(env::var("OUT_DIR").unwrap()).join("bindings.rs");
    fs::write(out_path, bindings_string.as_bytes()).expect("Couldn't write bindings!");
}
