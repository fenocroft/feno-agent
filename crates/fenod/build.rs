use std::{env, fs, path::PathBuf};

fn main() {
    println!("cargo:rerun-if-env-changed=FENO_UI_DIST_DIR");
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let dist = match env::var_os("FENO_UI_DIST_DIR").filter(|v| !v.is_empty()) {
        Some(path) => {
            let path = PathBuf::from(path)
                .canonicalize()
                .expect("resolve FENO_UI_DIST_DIR");
            assert!(path.join("index.html").is_file(), "missing UI index.html");
            println!("cargo:rerun-if-changed={}", path.display());
            path
        }
        None => {
            let dir = out.join("status");
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("index.html"), "<!doctype html><html lang=en><meta charset=utf-8><title>FenoCroft</title><h1>FenoCroft</h1><p>This build of fenod has no embedded UI. Use the feno CLI or rebuild with FENO_UI_DIST_DIR.</p></html>").unwrap();
            dir
        }
    };
    fs::write(
        out.join("assets.rs"),
        format!(
            "#[derive(rust_embed::RustEmbed)]\n#[folder = {:?}]\nstruct Assets;\n",
            dist.to_str().expect("UTF-8 asset path")
        ),
    )
    .unwrap();
}
