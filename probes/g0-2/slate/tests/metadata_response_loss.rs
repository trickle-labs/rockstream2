#[test]
fn azure_metadata_response_loss_cannot_open_the_non_test_sas_gate() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_g0-2-slate-probe"))
        .env_clear()
        .args(["azure-metadata-loss", "unused"])
        .env("ROCKSTREAM_G02_BACKEND", "azure")
        .env("ROCKSTREAM_G02_AZURE_AUTH", "delegation-sas")
        .env(
            "ROCKSTREAM_G02_RUN_ID",
            "05ee9f39-ef2b-4a88-b75c-942a5c8a84f6",
        )
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains(
            "SAS mode is disabled until disposable preflight and independent watchdog are wired"
        ),
        "{error}"
    );
}
