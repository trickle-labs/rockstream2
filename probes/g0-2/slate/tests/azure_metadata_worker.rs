use std::{
    io::Write,
    process::{Command, Stdio},
};

#[test]
fn standalone_worker_refuses_unbound_stdin_even_with_azure_environment() {
    for mode in [
        "azure-serialized-worker",
        "azure-layout-worker",
        "azure-crash-publish-worker",
        "azure-crash-recover-worker",
    ] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_g0-2-slate-probe"))
            .arg(mode)
            .env("ROCKSTREAM_G02_BACKEND", "azure")
            .env("ROCKSTREAM_G02_AZURE_AUTH", "delegation-sas")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"{\"authorized\":true}\n")
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8(output.stderr)
            .unwrap()
            .contains("Azure serialized worker handoff refused"));
    }
}
