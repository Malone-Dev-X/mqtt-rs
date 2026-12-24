//! Generate embedded Fluent catalog tables at build time.

use std::{env, error::Error, fs, path::PathBuf};

fn main() -> Result<(), Box<dyn Error>> {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let mut generated = String::new();
    println!("cargo:rerun-if-changed=locales");
    for (language, constant) in [("en", "EN"), ("zh-CN", "ZH_CN")] {
        generated.push_str(&format!(
            "pub const {constant}: &[CatalogResource<'static>] = &[\n"
        ));
        for file in ["common.ftl", "cli.ftl", "python.ftl"] {
            let relative = format!("/locales/{language}/{file}");
            let path = root.join("locales").join(language).join(file);
            println!("cargo:rerun-if-changed={}", path.display());
            if file == "common.ftl" || path.is_file() {
                generated.push_str(&format!(
                    "CatalogResource {{ name: {file:?}, source: include_str!(concat!(env!(\"CARGO_MANIFEST_DIR\"), {relative:?})) }},\n"
                ));
            }
        }
        generated.push_str("];\n");
    }
    fs::write(
        PathBuf::from(env::var("OUT_DIR")?).join("catalogs.rs"),
        generated,
    )?;
    Ok(())
}
