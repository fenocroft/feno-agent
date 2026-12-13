use std::{fs, path::Path, process::Command};

fn run(cwd: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_xtask"));
    command.current_dir(cwd).arg("export-ui-types");
    command
}

#[test]
fn ts_rs_export_sync_test() {
    let checkout = tempfile::tempdir().unwrap();

    let check = run(checkout.path()).arg("--check").output().unwrap();
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );

    let path = checkout
        .path()
        .join("packages/ui/src/api/feno-api-types.ts");
    let export = run(checkout.path())
        .arg("--out")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        export.status.success(),
        "{}",
        String::from_utf8_lossy(&export.stderr)
    );
    assert_eq!(
        fs::read(&path).unwrap(),
        include_bytes!("../feno-api-types.ts"),
        "standalone snapshot and custom export must match byte for byte",
    );
    assert!(
        run(checkout.path())
            .arg("--check")
            .arg("--out")
            .arg(&path)
            .output()
            .unwrap()
            .status
            .success()
    );

    fs::write(&path, "// deliberately stale\n").unwrap();
    let stale = run(checkout.path())
        .arg("--check")
        .arg("--out")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!stale.status.success());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("out of date"));
    assert_eq!(fs::read_to_string(path).unwrap(), "// deliberately stale\n");
}
