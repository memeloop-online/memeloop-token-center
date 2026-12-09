// Appended to the fixed RustFS test module only inside the disposable CI checkout.
#[tokio::test]
#[ignore = "existing archive-contract GHA temporary-volume readback only"]
async fn scanner_archive_contract_reads_actual_bootstrap_marker() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").as_deref(), Ok("true"));
    let temp = std::fs::canonicalize(std::env::var("RUNNER_TEMP").unwrap()).unwrap();
    let root = std::fs::canonicalize(std::env::var("RUSTFS_CONTRACT_VOLUME_ROOT").unwrap()).unwrap();
    assert_eq!(root.parent(), Some(temp.as_path()));
    assert_eq!(root.file_name().unwrap(), "rustfs-contract-native-volume");
    let expected: u64 = std::env::var("RUSTFS_CONTRACT_EXPECT_EPOCH").unwrap().parse().unwrap();
    assert!(expected > 0);
    let store = setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(&root, false, 1, 1, 1, true).await;
    let bytes = read_config(store, DATA_USAGE_OBJ_NAME_PATH.as_str()).await.expect("read actual persisted usage from native volume");
    let marker: DataUsageInfo = serde_json::from_slice(&bytes).expect("decode actual persisted marker");
    assert!(data_usage_info_is_bootstrap_pending(&marker), "persisted primary must still be bootstrap-pending");
    assert_eq!(marker.scanner_epoch, Some(expected), "persisted epoch must match actual reset response");
    println!("native-bootstrap-marker epoch={expected} pending=true");
}
