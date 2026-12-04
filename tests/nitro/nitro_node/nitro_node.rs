use alloy::{
    primitives::{U256, address},
    providers::{Provider, ProviderBuilder},
    sol,
};
use std::{
    process::{Command, Stdio},
    sync::OnceLock,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const COMPOSE_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/e2e/nitro");
const UNUSED_CAS_FEED_URL: &str = "ws://unused.invalid";
const UNUSED_CAS_CALLDATA_RPC_URL: &str = "http://unused.invalid";
const UNUSED_SEQUENCER_INBOX_ADDRESS: &str = "0x0000000000000000000000000000000000000000";

sol! {
    #[sol(rpc)]
    interface ArbSys {
        function arbOSVersion() external view returns (uint256);
    }
}

fn nitro_version_matches(reported: &str, expected: &str) -> bool {
    reported
        .split('/')
        .any(|part| part.split(['-', '+']).next() == Some(expected))
}

#[test]
fn test_nitro_client_version_matches_release() {
    let reported = "nitro/v3.12.4+960ca0a-20261110T061047Z/linux-arm64/go1.25.12";
    assert!(nitro_version_matches(reported, "v3.12.4"));
    assert!(!nitro_version_matches(reported, "v3.12.1"));
    assert!(!nitro_version_matches(reported, "v3.12.40"));
    assert!(nitro_version_matches(
        "nitro/v3.12.4-960ca0a/linux-amd64/go1.25.12",
        "v3.12.4"
    ));
}

pub(crate) async fn check_arbos_version(rpc_url: &str) -> Result<(), String> {
    let expected_version = if cfg!(feature = "nitro-v3_12_1") {
        61u64
    } else {
        40u64
    };
    let provider = ProviderBuilder::new().connect_http(
        rpc_url
            .parse()
            .map_err(|err| format!("invalid Nitro RPC URL {rpc_url}: {err}"))?,
    );
    if let Ok(expected) = std::env::var("NITRO_EXPECTED_VERSION") {
        let reported = provider
            .get_client_version()
            .await
            .map_err(|err| format!("failed to query Nitro client version: {err}"))?;
        if !nitro_version_matches(&reported, &expected) {
            return Err(format!(
                "expected Nitro {expected} at {rpc_url}, but web3_clientVersion reported {reported}"
            ));
        }
        println!("Verified Nitro {expected} at {rpc_url} ({reported})");
    }
    let arb_sys = ArbSys::new(
        address!("0000000000000000000000000000000000000064"),
        provider,
    );
    let reported = arb_sys
        .arbOSVersion()
        .call()
        .await
        .map_err(|err| format!("failed to query active ArbOS version: {err}"))?;
    // ArbSys adds 55 to the internal Nitro ArbOS version.
    if reported != U256::from(expected_version + 55) {
        return Err(format!(
            "expected ArbOS {expected_version} at {rpc_url}, but ArbSys reported {reported}"
        ));
    }
    println!("Verified active ArbOS {expected_version} at {rpc_url} (ArbSys reported {reported})");
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub struct NitroNodeConfig {
    pub no_l2_traffic: bool,
}

pub struct NitroNode {
    _config: NitroNodeConfig,
    _lifecycle_permit: Option<OwnedSemaphorePermit>,
}

fn compose_lifecycle_semaphore() -> &'static std::sync::Arc<Semaphore> {
    static SEMAPHORE: OnceLock<std::sync::Arc<Semaphore>> = OnceLock::new();
    SEMAPHORE.get_or_init(|| std::sync::Arc::new(Semaphore::new(2)))
}

fn compose_command() -> Command {
    let mut command = Command::new("docker");
    command
        .current_dir(COMPOSE_DIR)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("CAS_FEED_URL", UNUSED_CAS_FEED_URL)
        .env("CAS_CALLDATA_RPC_URL", UNUSED_CAS_CALLDATA_RPC_URL)
        .env("SEQUENCER_INBOX_ADDRESS", UNUSED_SEQUENCER_INBOX_ADDRESS);
    command
}

fn run_compose_result(args: &[&str]) -> Result<(), String> {
    let status = compose_command()
        .args(args)
        .status()
        .map_err(|err| format!("failed to run docker compose {args:?}: {err}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("docker compose failed: {args:?}"))
    }
}

fn run_compose(args: &[&str]) {
    if let Err(err) = run_compose_result(args) {
        panic!("{err}");
    }
}

const COMPOSE_PROFILES: [&str; 8] = [
    "--profile",
    "poster",
    "--profile",
    "deploy",
    "--profile",
    "anytrust",
    "--profile",
    "validator",
];

/// Where failed tests save container logs. CI uploads this directory as an artifact.
const E2E_LOG_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/target/e2e-logs");

/// Save every compose service's logs, interleaved and timestamped, to
/// `target/e2e-logs/<test name>.log`. Called on a failing test before teardown removes the
/// containers.
fn save_service_logs() {
    let test_name = std::thread::current()
        .name()
        .unwrap_or("unknown-test")
        .replace("::", "__");
    let path = std::path::Path::new(E2E_LOG_DIR).join(format!("{test_name}.log"));
    let saved = std::fs::create_dir_all(E2E_LOG_DIR)
        .and_then(|()| std::fs::File::create(&path))
        .and_then(|file| {
            compose_command()
                .stdout(file)
                .args(["compose"])
                .args(COMPOSE_PROFILES)
                .args(["logs", "--no-color", "--timestamps"])
                .status()
        });
    match saved {
        Ok(_) => eprintln!("saved container logs to {}", path.display()),
        Err(err) => eprintln!("could not save container logs to {}: {err}", path.display()),
    }
}

fn compose_down_status() -> std::io::Result<std::process::ExitStatus> {
    compose_command()
        .args(["compose"])
        .args(COMPOSE_PROFILES)
        .args(["down", "-v", "--remove-orphans"])
        .status()
}

impl NitroNode {
    pub async fn start(config: NitroNodeConfig) -> Self {
        let lifecycle_permit = compose_lifecycle_semaphore()
            .clone()
            .acquire_owned()
            .await
            .expect("lifecycle semaphore closed");

        let _ = compose_down_status();

        let startup = async {
            println!("Loading pre-deployed L1 state");

            run_compose_result(&[
                "compose",
                "up",
                "-d",
                "--wait",
                "l1-anvil",
                "espresso-dev-node",
            ])?;

            let mut args: Vec<&str> = vec!["compose", "up", "-d", "--wait", "sequencer"];
            if !config.no_l2_traffic {
                args.push("tx-generator");
            }
            run_compose_result(&args)?;
            check_arbos_version("http://localhost:8547").await
        }
        .await;

        if let Err(err) = startup {
            save_service_logs();
            let _ = compose_down_status();
            panic!("{err}");
        }

        println!("Nitro stack ready (L1 + sequencer)");

        Self {
            _config: config,
            _lifecycle_permit: Some(lifecycle_permit),
        }
    }

    pub fn start_poster(
        &self,
        cas_feed_url: &str,
        cas_calldata_rpc_url: &str,
        sequencer_inbox_address: &str,
    ) {
        let _ = compose_command()
            .args([
                "compose",
                "--profile",
                "poster",
                "rm",
                "-f",
                "-s",
                "-v",
                "poster",
            ])
            .status();

        let status = compose_command()
            .args([
                "compose",
                "--profile",
                "poster",
                "up",
                "-d",
                "--wait",
                "poster",
            ])
            .env("CAS_FEED_URL", cas_feed_url)
            .env("CAS_CALLDATA_RPC_URL", cas_calldata_rpc_url)
            .env("SEQUENCER_INBOX_ADDRESS", sequencer_inbox_address)
            .status()
            .expect("failed to run `docker compose up --wait poster`");
        assert!(status.success(), "`docker compose up --wait poster` failed");
    }

    pub fn start_das_committee(&self, sequencer_inbox_address: &str) {
        let status = compose_command()
            .args([
                "compose",
                "--profile",
                "anytrust",
                "up",
                "-d",
                "--wait",
                "das-committee-a",
                "das-committee-b",
                "das-mirror",
            ])
            .env("SEQUENCER_INBOX_ADDRESS", sequencer_inbox_address)
            .status()
            .expect("failed to run `docker compose up --wait das-committee`");
        assert!(
            status.success(),
            "`docker compose up --wait das-committee` failed"
        );
    }

    pub fn start_anytrust_daprovider(&self, sequencer_inbox_address: &str) {
        let status = compose_command()
            .args([
                "compose",
                "--profile",
                "anytrust",
                "up",
                "-d",
                "--wait",
                "daprovider-anytrust",
            ])
            .env("SEQUENCER_INBOX_ADDRESS", sequencer_inbox_address)
            .status()
            .expect("failed to run `docker compose up --wait daprovider-anytrust`");
        assert!(
            status.success(),
            "`docker compose up --wait daprovider-anytrust` failed"
        );
    }

    pub fn stop_poster(&self) {
        run_compose(&["compose", "--profile", "poster", "stop", "poster"]);
    }

    pub fn start_block_validator(&self) {
        run_compose(&[
            "compose",
            "--profile",
            "validator",
            "up",
            "-d",
            "--wait",
            "validator",
        ]);
    }

    pub fn pause_espresso_dev_node(&self) {
        run_compose(&["compose", "pause", "espresso-dev-node"]);
    }

    pub fn unpause_espresso_dev_node(&self) {
        run_compose(&["compose", "unpause", "espresso-dev-node"]);
    }

    pub fn stop_tx_generator(&self) {
        run_compose(&["compose", "stop", "tx-generator"]);
    }

    pub fn stop(&self) {
        // A failing test unwinds through here; keep the containers' logs before removing them.
        if std::thread::panicking() {
            save_service_logs();
        }
        let _ = run_compose_result(&["compose", "unpause", "espresso-dev-node"]);
        let status = compose_down_status();

        match status {
            Ok(s) if s.success() => {}
            Ok(s) => {
                let msg = format!("`docker compose down -v` exited with status: {s}");
                if std::thread::panicking() {
                    eprintln!("ERROR during cleanup: {msg}");
                } else {
                    panic!("{}", msg);
                }
            }
            Err(err) => {
                let msg = format!("`docker compose down -v` failed to execute: {err}");
                if std::thread::panicking() {
                    eprintln!("ERROR during cleanup: {msg}");
                } else {
                    panic!("{}", msg);
                }
            }
        }
    }
}

impl Drop for NitroNode {
    fn drop(&mut self) {
        self.stop();
    }
}
