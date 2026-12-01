//! Registers every `src/jobs/<id>_<name>.rs` file, so each port is one new file and ports never conflict.
use std::{env, fs, path::Path};

fn main() {
    let dir = Path::new(&env::var("CARGO_MANIFEST_DIR").unwrap()).join("src/jobs");
    println!("cargo:rerun-if-changed={}", dir.display());
    let mut mods: Vec<String> = fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "rs"))
        .map(|p| p.file_stem().unwrap().to_string_lossy().into_owned())
        .collect();
    mods.sort();
    let mut src = String::new();
    for m in &mods {
        src += &format!(
            "#[path = {:?}]\npub mod {m};\n",
            dir.join(format!("{m}.rs")).display().to_string()
        );
    }
    src += "\n/// Every ported job, in file-name order.\npub fn registered() -> Vec<&'static dyn telemetry_core::Job> {\n    vec![";
    for m in &mods {
        src += &format!("&{m}::JOB, ");
    }
    src += "]\n}\n";
    fs::write(
        Path::new(&env::var("OUT_DIR").unwrap()).join("registry.rs"),
        src,
    )
    .unwrap();
}
