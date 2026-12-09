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
    let next: u64 = std::env::var("RUSTFS_CONTRACT_EXPECT_NEXT_CYCLE").unwrap().parse().unwrap();
    let stage = std::env::var("RUSTFS_CONTRACT_MARKER_STAGE").unwrap();
    assert!(stage == "before-restart" || stage == "after-restart");
    let store = setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(&root, false, 1, 1, 1, true).await;
    let fence_bytes = read_config(store.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str())
        .await.expect("read the actual persisted scanner cycle fence");
    let (fence, fence_epoch) = decode_scanner_cycle_state(&fence_bytes).expect("decode the persisted scanner fence");
    let bytes = read_config(store, DATA_USAGE_OBJ_NAME_PATH.as_str()).await.expect("read actual persisted usage from native volume");
    let marker: DataUsageInfo = serde_json::from_slice(&bytes).expect("decode actual persisted usage");
    if data_usage_info_is_bootstrap_pending(&marker) {
        assert_eq!(marker.scanner_epoch, Some(expected), "pending marker must retain reset epoch");
        assert_eq!(fence_epoch, expected, "pending marker must match persisted fence epoch");
        assert_eq!(fence.next, next, "pending marker must retain reset next_cycle");
        println!("native-bootstrap stage={stage} outcome=pending epoch={expected} next_cycle={next}");
    } else {
        assert_eq!(stage, "after-restart", "before restart requires the actual bootstrap marker");
        let successor = expected.checked_add(1).expect("reset epoch must have a direct successor");
        assert_eq!(marker.scanner_epoch, Some(successor), "only the immediately succeeding epoch is allowed");
        assert_eq!(fence_epoch, successor, "converged usage must match persisted fence epoch");
        assert!(marker.is_complete_bucket_usage_snapshot(), "successor must satisfy the product completeness predicate");
        assert!(marker.usage_snapshot_complete && !marker.usage_snapshot_partial
            && marker.usage_snapshot_converged == Some(true) && !marker.usage_snapshot_bootstrap_pending,
            "successor must be a complete converged snapshot");
        let cycle = marker.scanner_cycle.expect("successor must carry an actual scanner cycle");
        assert!(cycle >= next, "successor cycle cannot precede reset next_cycle");
        assert_eq!(cycle.checked_add(1), Some(fence.next), "persisted fence must name the next cycle after the snapshot");
        println!("native-bootstrap stage={stage} outcome=converged epoch={successor} cycle={cycle} next_cycle={}", fence.next);
    }
}
