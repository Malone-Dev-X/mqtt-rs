//! Copy the Python type stub and `py.typed` marker into the build output.

use std::{env, error::Error, fs, path::PathBuf};

fn main() -> Result<(), Box<dyn Error>> {
    let manifest = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let out = PathBuf::from(env::var("OUT_DIR")?);
    fs::create_dir_all(&out)?;
    fs::copy(manifest.join("pyrs_mqtt.pyi"), out.join("__init__.pyi"))?;
    fs::write(out.join("py.typed"), b"")?;
    println!("cargo:rerun-if-changed=pyrs_mqtt.pyi");
    println!("cargo:rerun-if-changed=py.typed");
    Ok(())
}
