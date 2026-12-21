use crate::{
    ENGINES, Run,
    release::{Files, checksums},
    wait_ready,
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Compression, write::GzEncoder};
use std::{
    env,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command},
};

fn maven(module: &str, cache: Option<&Path>) -> Command {
    let mut cmd = Command::new("mvn");
    cmd.args(["-B", "-ntp", "-f", &format!("{module}/pom.xml")]);
    if let Some(cache) = cache {
        cmd.arg(format!(
            "-Dmaven.repo.local={}",
            cache.join("repository").display()
        ));
    }
    cmd
}
fn jar(module: &str, docs: bool) -> Result<PathBuf> {
    let prefix = format!("lakewatch-{}-", module.trim_start_matches("java-"));
    let mut jars = Vec::new();
    for file in fs::read_dir(format!("{module}/target"))? {
        let path = file?.path();
        let name = path.file_name().unwrap().to_string_lossy();
        if name.starts_with(&prefix)
            && name.ends_with(".jar")
            && name.ends_with("-javadoc.jar") == docs
        {
            jars.push(path);
        }
    }
    ensure!(
        jars.len() == 1,
        "Expected one matching JAR for {module}, found {jars:?}"
    );
    Ok(jars.remove(0))
}

fn thin(name: &str) -> bool {
    !["io/grpc/", "com/google/protobuf/", "lakewatch/v1/"]
        .iter()
        .any(|prefix| name.starts_with(prefix) || name.contains(&format!("/{prefix}")))
}

// Runs in the Maven container. Each engine has its own cache and classpath.
pub fn package() -> Result<()> {
    let mut files = Files::new();
    for engine in ENGINES {
        maven(engine, Some(&Path::new("/cache").join(engine)))
            .arg("package")
            .run()?;
        let runtime = jar(engine, false)?;
        let archive = zip::ZipArchive::new(File::open(&runtime)?)?;
        ensure!(
            archive.file_names().all(thin),
            "Unexpected transport dependency in {engine}"
        );
        for path in [runtime, jar(engine, true)?] {
            files.insert(
                path.file_name().unwrap().to_string_lossy().into_owned(),
                fs::read(path)?,
            );
        }
        files.insert(
            format!("{engine}.md"),
            fs::read(format!("{engine}/README.md"))?,
        );
    }
    maven("java-grpc", Some(Path::new("/cache/flink")))
        .arg("package")
        .run()?;
    let plugin = jar("java-grpc", false)?;
    let classes = tempfile::tempdir()?;
    let runtime = jar("hudi-flink", false)?;
    Command::new("javac")
        .arg("-cp")
        .arg(&runtime)
        .arg("-d")
        .arg(classes.path())
        .arg("tools/TransportCheck.java")
        .run()?;
    let mut cp = vec![classes.path(), &runtime];
    for enabled in [false, true] {
        if enabled {
            cp.push(&plugin);
        }
        Command::new("java")
            .arg("-cp")
            .arg(env::join_paths(&cp)?)
            .arg("io.transductive.lakewatch.TransportCheck")
            .arg(enabled.to_string())
            .run()?;
    }
    files.insert(
        plugin.file_name().unwrap().to_string_lossy().into_owned(),
        fs::read(plugin)?,
    );
    for file in ["lakewatch.proto", "SDK-v1.md", "reader-v1.jsonl"] {
        files.insert(file.to_string(), fs::read(format!("proto/{file}"))?);
    }
    for file in ["LICENSE", "NOTICE"] {
        files.insert(file.to_string(), fs::read(file)?);
    }
    for entry in fs::read_dir("licenses")? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "txt") {
            files.insert(
                path.file_name().unwrap().to_string_lossy().into_owned(),
                fs::read(path)?,
            );
        }
    }
    files.insert("SHA256SUMS".into(), checksums(&files).into_bytes());
    let output = File::create("/dist/lakewatch-sdk-v1.tar.gz")?;
    let mut tar = tar::Builder::new(GzEncoder::new(output, Compression::fast()));
    for (name, data) in files {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        tar.append_data(&mut header, name, data.as_slice())?;
    }
    tar.into_inner()?.finish()?;
    Ok(())
}

const URL: &str = "http://127.0.0.1:7878/lakewatch/";
fn ci_env(cmd: &mut Command, password: &Path) {
    cmd.env_remove("LAKEWATCH_BASIC_PASSWORD")
        .env_remove("LAKEWATCH_REPORT_ENDPOINT")
        .env_remove("LAKEWATCH_GRPC_JAR")
        .env("LAKEWATCH_BASIC_USER", "ci")
        .env("LAKEWATCH_BASIC_PASSWORD_FILE", password)
        .env("LAKEWATCH_URL", URL)
        .env("LAKEWATCH_BASE_PATH", "/lakewatch")
        .env("LAKEWATCH_DATABASE_URL", "memory")
        .env("SPARK_LOCAL_IP", "127.0.0.1");
}

pub fn mixed(ci: Option<&Path>) -> Result<()> {
    let dir = tempfile::Builder::new().prefix("mixed_").tempdir()?;
    let mut cache = PathBuf::from("/cache");
    let mut endpoint = env::var("LAKEWATCH_URL").unwrap_or_default();
    let mut plugin = None;
    if let Some(password) = ci {
        let mut build = maven("java-grpc", None);
        ci_env(&mut build, password);
        build.arg("package").run()?;
        plugin = Some(env::current_dir()?.join(jar("java-grpc", false)?));
        endpoint = URL.to_owned();
        cache = env::var_os("RUNNER_TEMP")
            .map(PathBuf::from)
            .unwrap_or_else(env::temp_dir)
            .join("mixed");
    }
    let snapshots = env::var("LAKEWATCH_MIXED_SNAPSHOTS")
        .unwrap_or_else(|_| if ci.is_some() { "8" } else { "10" }.into());
    let reader = |engine: &str| {
        let mut cmd = maven(engine, Some(&cache.join(engine)));
        if let (Some(password), Some(jar)) = (ci, &plugin) {
            ci_env(&mut cmd, password);
            cmd.env("LAKEWATCH_GRPC_JAR", jar)
                .env("LAKEWATCH_REPORT_ENDPOINT", "grpc://127.0.0.1:50051");
        }
        cmd.args(["-Psmoke", "-Dit.test=MixedReadersIT"])
            .arg(format!("-Dlakewatch.mixed={}", dir.path().display()))
            .arg(format!("-Dlakewatch.url={endpoint}"))
            .arg(format!("-Dlakewatch.snapshots={snapshots}"))
            .arg("verify");
        cmd
    };
    let mut spark = reader("spark").spawn()?;
    let flink = reader("flink").run();
    if flink.is_err() {
        for signal in ["stop", "ready"] {
            let _ = File::create(dir.path().join(signal));
        }
    }
    let status = spark.wait()?;
    flink?;
    ensure!(status.success(), "Spark failed with {status}");
    Ok(())
}

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub fn ci() -> Result<()> {
    let engine = env::var("LAKEWATCH_SMOKE_ENGINE").context("Set LAKEWATCH_SMOKE_ENGINE")?;
    ensure!(
        ENGINES.contains(&engine.as_str()) || engine == "mixed",
        "Unsupported engine"
    );
    let mut secret = tempfile::NamedTempFile::new()?;
    let password = STANDARD.encode(rand::random::<[u8; 24]>());
    secret.write_all(password.as_bytes())?;
    let binary = env::var_os("LAKEWATCH_TEST_SERVER")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new("bin").join(format!("lakewatch{}", env::consts::EXE_SUFFIX)));
    // The Actions artifact download loses the executable flag.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700))?;
    }
    let mut cmd = Command::new(binary);
    ci_env(&mut cmd, secret.path());
    let _server = Server(cmd.spawn()?);
    let auth = format!("Basic {}", STANDARD.encode(format!("ci:{password}")));
    wait_ready(|| {
        ureq::get(format!("{URL}healthz"))
            .header("authorization", &auth)
            .call()
            .is_ok_and(|r| r.status() == 200)
    })?;
    if engine == "mixed" {
        return mixed(Some(secret.path()));
    }
    let mut cmd = maven(&engine, None);
    ci_env(&mut cmd, secret.path());
    cmd.args(["-Psmoke", "verify"]).run()
}

#[test]
fn rejects_bundled_transports() {
    assert!(thin("io/transductive/lakewatch/LakewatchSpark.class"));
    for name in [
        "io/grpc/Channel.class",
        "shade/com/google/protobuf/Any.class",
        "lakewatch/v1/Event.class",
    ] {
        assert!(!thin(name));
    }
}
