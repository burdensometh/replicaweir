#![allow(dead_code)]

use replicaweir::{model::TimelineId, transport::Client};
use std::{
    fs,
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

pub struct Fixture(PathBuf);

impl Fixture {
    pub fn new() -> Self {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let root =
            std::env::temp_dir().join(format!("replicaweir-test-{}-{id}", std::process::id()));
        fs::create_dir(&root).unwrap();
        Self(root)
    }

    pub fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

pub fn id(value: &str) -> TimelineId {
    TimelineId::new(value).unwrap()
}

pub fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_replicaweir"))
}

pub fn run(args: &[&str]) -> Output {
    bin().args(args).output().unwrap()
}

pub fn ok(args: &[&str]) -> String {
    let output = run(args);
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

pub fn path(path: &Path) -> &str {
    path.to_str().unwrap()
}

pub struct Service {
    child: Child,
    pub address: SocketAddr,
}

impl Service {
    pub fn start(kind: &str, root: &Path, flags: &[&str]) -> Self {
        let command = format!("serve-{kind}");
        let mut child = bin()
            .args([&command, path(root), "127.0.0.1:0"])
            .args(flags)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        let address = ready
            .trim()
            .strip_prefix(&format!("ready {kind} "))
            .unwrap_or_else(|| panic!("service failed to start: {ready:?}"))
            .parse()
            .unwrap();
        Self { child, address }
    }

    pub fn client(&self) -> Client {
        Client::new(self.address).unwrap()
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        self.child.wait().unwrap();
    }
}
