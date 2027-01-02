//! Run from the repository root via cargo xtask. Docker also uses this binary inside Maven.
mod java;
mod kafka;
mod notices;
mod release;
mod site;
mod smoke;

use anyhow::{Context, Result, bail, ensure};
use std::{
    env, fs,
    process::{Command, Stdio},
    thread,
    time::Duration,
};

const SDK: &str = "dist/lakecursor-sdk-v1.tar.gz";
const SITE: &str = "dist/lakecursor-site.zip";

trait Run {
    fn run(&mut self) -> Result<()>;
    fn read(&mut self) -> Result<String>;
}
impl Run for Command {
    fn run(&mut self) -> Result<()> {
        let status = self
            .status()
            .with_context(|| format!("Starting {:?}", self.get_program()))?;
        ensure!(
            status.success(),
            "{:?} exited with {status}",
            self.get_program()
        );
        Ok(())
    }
    fn read(&mut self) -> Result<String> {
        let output = self
            .stderr(Stdio::inherit())
            .output()
            .with_context(|| format!("Starting {:?}", self.get_program()))?;
        ensure!(
            output.status.success(),
            "{:?} exited with {}",
            self.get_program(),
            output.status
        );
        Ok(String::from_utf8(output.stdout)?.trim().to_string())
    }
}

fn docker(args: &[&str]) -> Command {
    let mut cmd = Command::new("docker");
    cmd.args(args);
    cmd
}
fn source_compose(args: &[&str]) -> Command {
    let mut cmd = docker(&["compose", "-f", "compose.tools.yaml"]);
    cmd.args(args);
    cmd
}
struct Container(String);
impl Container {
    fn start(args: &[&str]) -> Result<Self> {
        let id = docker(&["run", "--rm", "-d"]).args(args).read()?;
        ensure!(!id.is_empty(), "Docker returned no container ID");
        Ok(Self(id))
    }
}
impl Drop for Container {
    fn drop(&mut self) {
        if let Err(err) = docker(&["stop", &self.0]).run() {
            eprintln!("Stopping {}: {err}", self.0);
        }
    }
}

fn wait_ready(mut ready: impl FnMut() -> bool) -> Result<()> {
    for _ in 0..60 {
        if ready() {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(500));
    }
    bail!("Test service did not become ready in 30 seconds")
}

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let task = args.next().unwrap_or_default();
    let extra = args.collect::<Vec<_>>();
    if !matches!(
        task.as_str(),
        "bench" | "bench:browser" | "bench-client" | "smoke:catchup" | "smoke:rescale"
    ) {
        ensure!(extra.is_empty(), "Unexpected arguments for {task}");
    }
    match task.as_str() {
        "release:check" => release::version().map(|_| ()),
        "release:validation" => release::validation::select(),
        "release:bundle" => release::bundle(false),
        "release:bundle-published" => release::bundle(true),
        "release:publish" => release::publish(),
        "images:stage" => release::images(false),
        "images:publish" => release::images(true),
        "images:promote" => release::promote(),
        "sdk" => {
            let version = release::version()?;
            fs::create_dir_all("dist")?;
            source_compose(&["run", "--build", "--rm", "sdk"]).run()?;
            release::sdk(&version).map(|_| ())
        }
        "sdk:verify" => release::sdk(&release::version()?).map(|_| ()),
        "sdk-jars" => java::package(false),
        "sdk-native" => java::package(true),
        "smoke:mixed" => smoke::mixed(false),
        "smoke:kafka" => kafka::smoke(),
        "smoke:table-topic" => kafka::table_topic_smoke(false),
        "smoke:table-topic:published" => kafka::table_topic_smoke(true),
        "smoke:published" => smoke::mixed(true),
        "site:build" | "site:serve" => site::build(task == "site:serve"),
        "site:release" => site::from_release(),
        "test:postgres" => smoke::postgres(),
        "service-test" => smoke::service_test(),
        "server-notices" => notices::server(),
        "ci:rust" => smoke::ci_rust(),
        "ci:matrix" => java::ci_matrix(),
        "ci:smoke" => java::ci(),
        "example" | "example:catchup" => smoke::example(task == "example:catchup"),
        "bench:browser" => smoke::browser_bench(&extra),
        "bench" | "bench-client" => smoke::bench(&extra, task == "bench-client"),
        "smoke:catchup" | "smoke:rescale" => smoke::flink(&task[6..], &extra),
        _ => bail!("Unknown xtask {task:?}. Run mise tasks to list the project commands."),
    }
}
