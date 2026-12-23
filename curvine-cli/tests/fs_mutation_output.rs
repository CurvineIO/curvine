use std::process::Command;

#[test]
fn fs_mutations_fail_without_writing_to_stdout() {
    let conf_dir = tempfile::tempdir().expect("create test config directory");
    let conf_path = conf_dir.path().join("curvine.toml");
    std::fs::write(
        &conf_path,
        "[client]\nrpc_retry_max_duration_ms = 1\nconn_timeout_ms = 100\nrpc_timeout_ms = 100\n\
         [cli.log]\nlog_dir = \"stderr\"\n",
    )
    .expect("write test config");

    let local_file = conf_dir.path().join("upload.txt");
    std::fs::write(&local_file, b"test upload").expect("write local input file");
    let local_file = local_file.to_str().expect("UTF-8 local input path");
    let remote_path = "/curvine-cli-output-test";
    let destination = "/curvine-cli-output-test-dst";

    let cases: &[(&[&str], &[&str])] = &[
        (&["mkdir", remote_path], &["Directory created successfully"]),
        (
            &["touch", remote_path],
            &["Created empty file:", "Updated timestamp:"],
        ),
        (&["mv", remote_path, destination], &["Renamed "]),
        (
            &["rm", remote_path],
            &[
                "Staged for background purge:",
                "Moved to /.Trash:",
                "Deleted permanently:",
            ],
        ),
        (&["chmod", "644", remote_path], &["Changed permission"]),
        (&["chown", "alice", remote_path], &["Changed owner/group"]),
        (
            &["put", local_file, remote_path],
            &["Successfully uploaded"],
        ),
    ];

    for &(args, success_messages) in cases {
        let output = Command::new(env!("CARGO_BIN_EXE_curvine-cli"))
            .env_remove("CURVINE_CONF_FILE")
            .arg("--conf")
            .arg(&conf_path)
            .args(["--master-addrs", "127.0.0.1:1"])
            .arg("fs")
            .args(args)
            .output()
            .expect("run curvine-cli fs mutation");

        assert!(!output.status.success(), "{args:?} unexpectedly succeeded");
        assert!(
            output.stdout.is_empty(),
            "{args:?} wrote to stdout: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("Error:"), "{args:?} stderr: {stderr}");

        for message in success_messages {
            assert!(
                !stderr.contains(message),
                "{args:?} reported success on failure: {stderr}"
            );
        }

        if args[0] == "put" {
            assert!(
                stderr.contains("Uploading "),
                "{args:?} failed before starting the upload: {stderr}"
            );
        }
    }
}
