use clap::CommandFactory;
use curvine_cli::cmds::FsCommand;
use std::num::NonZeroU64;

#[test]
fn quota_sizes_are_normalized_to_bytes_before_rpc() {
    let mut cmd = FsCommand::command();
    for (size, bytes) in [
        ("107374182400", 100 << 30),
        ("100GB", 100 << 30),
        ("100g", 100 << 30),
        ("100GiB", 100 << 30),
        ("2MiB", 2 << 20),
        ("100TB", 100 << 40),
        ("16383.999999999999999999PB", u64::MAX),
        ("1.5pb", 3 << 49),
        ("1.1 KB", 1126),
        ("9007199254740993B", 9007199254740993),
        ("18446744073709551615", u64::MAX),
    ] {
        let args = cmd
            .try_get_matches_from_mut(["fs", "quota", "--set", size, "/mnt"])
            .unwrap();
        let quota = args.subcommand_matches("quota").unwrap();
        assert_eq!(
            quota.get_one::<NonZeroU64>("set").unwrap().get(),
            bytes,
            "{size}"
        );
    }
}

#[test]
fn quota_rejects_invalid_sizes_and_conflicting_flags() {
    let mut cmd = FsCommand::command();
    for size in [
        "0",
        "0TB",
        "GB",
        "1e6GB",
        "1字节",
        "0.1B",
        "-2G",
        "1.2.3GB",
        "1XB",
        "18446744073709551616",
        "16384PB",
    ] {
        assert!(
            cmd.try_get_matches_from_mut(["fs", "quota", "--set", size, "/mnt"])
                .is_err(),
            "{size}"
        );
    }
    assert!(cmd
        .try_get_matches_from_mut(["fs", "quota", "--set", "1G", "--clear", "/mnt"])
        .is_err());
}
