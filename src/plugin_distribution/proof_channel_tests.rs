//! Prototype only: this module is absent from production builds.
//! Socket messages are transport inputs, never installation authority.
use serde::{Deserialize, Serialize};
use std::{
    io::{Read, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    process::{Command, Stdio},
};

const HELPER: &str = "plugin_distribution::proof_channel_tests::channel_helper";
const BRIDGE: &str = "plugin_distribution::proof_channel_tests::runner_bridge";
const LIMIT: usize = 4096;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Frame {
    challenge: String,
    digest: String,
}

fn read_frame(stream: &mut UnixStream) -> std::io::Result<Frame> {
    let mut size = [0; 4];
    stream.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    if size > LIMIT {
        return Err(std::io::Error::other("oversized proof frame"));
    }
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes)?;
    serde_json::from_slice(&bytes).map_err(std::io::Error::other)
}

fn write_frame(stream: &mut UnixStream, frame: &Frame) {
    let bytes = serde_json::to_vec(frame).unwrap();
    stream
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&bytes).unwrap();
}

fn matches(frame: &Frame, challenge: &str, digest: &str) -> bool {
    super::valid_sha256_digest(&frame.digest)
        && frame.challenge == challenge
        && frame.digest == digest
}

#[test]
fn channel_helper() {
    let Some(path) = std::env::var_os("MTC_TEST_PROOF_SOCKET") else {
        return;
    };
    let mut stream = UnixStream::connect(path).unwrap();
    let frame = read_frame(&mut stream).unwrap();
    // A verifier subprocess receives neither the socket address nor its FD.
    let fd = std::os::fd::AsRawFd::as_raw_fd(&stream);
    let status = Command::new("/bin/sh")
        .env_clear()
        .args([
            "-c",
            &format!("test -z \"$MTC_TEST_PROOF_SOCKET\" && test ! -e /proc/self/fd/{fd}"),
        ])
        .status()
        .unwrap();
    assert!(status.success());
    write_frame(&mut stream, &frame);
}

#[tokio::test]
async fn runner_bridge() {
    let Some(path) = std::env::var_os("MTC_TEST_PROOF_SOCKET") else {
        return;
    };
    let mut command = crate::plugin_runtime_companions::plugin_installer_command().unwrap();
    assert!(
        command
            .arg("--exact")
            .arg(HELPER)
            .arg("--nocapture")
            .env("MTC_TEST_PROOF_SOCKET", path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .status()
            .await
            .unwrap()
            .success()
    );
}

#[test]
fn real_runner_permits_private_one_use_socket_without_forwarding_it() {
    let temporary = tempfile::tempdir().unwrap();
    std::fs::set_permissions(temporary.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let bin = temporary.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    std::fs::create_dir(temporary.path().join("lib")).unwrap();
    let executable = std::env::current_exe().unwrap();
    for name in ["host", "install-plugin-oci"] {
        std::fs::copy(&executable, bin.join(name)).unwrap();
    }
    let path = temporary.path().join("proof.sock");
    let listener = UnixListener::bind(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let challenge = uuid::Uuid::new_v4().to_string();
    let digest = format!("sha256:{}", "a".repeat(64));
    let mut child = Command::new(bin.join("host"))
        .env_clear()
        .env("MTC_TEST_PROOF_SOCKET", &path)
        .args(["--exact", BRIDGE, "--nocapture"])
        .spawn()
        .unwrap();
    listener.set_nonblocking(true).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    let mut stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if std::time::Instant::now() >= deadline {
                    let _ = child.kill();
                    panic!("runner socket connection deadline");
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Err(error) => panic!("{error}"),
        }
    };
    drop(listener);
    std::fs::remove_file(&path).unwrap();
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    write_frame(
        &mut stream,
        &Frame {
            challenge: challenge.clone(),
            digest: digest.clone(),
        },
    );
    let frame = read_frame(&mut stream).unwrap();
    assert!(matches(&frame, &challenge, &digest));
    assert!(!matches(&frame, "replayed-challenge", &digest));
    assert!(!matches(
        &frame,
        &challenge,
        &format!("sha256:{}", "b".repeat(64))
    ));
    assert!(child.wait().unwrap().success());
    assert!(!path.exists());
}

#[test]
fn rejects_oversized_or_unrecognized_frames() {
    for bytes in [
        ((LIMIT + 1) as u32).to_be_bytes().to_vec(),
        [2u32.to_be_bytes().as_slice(), b"{}"].concat(),
    ] {
        let (mut reader, mut writer) = UnixStream::pair().unwrap();
        writer.write_all(&bytes).unwrap();
        drop(writer);
        assert!(read_frame(&mut reader).is_err());
    }
}
