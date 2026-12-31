use crate::{
    Run,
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

// Slugs stay stable for the CI matrix, Compose tasks, guides and Javadoc URLs.
#[derive(Clone, Copy)]
pub(crate) struct Reader {
    pub slug: &'static str,
    pub dir: &'static str,
    pub artifact: &'static str,
}

pub(crate) const READERS: [Reader; 11] = [
    Reader {
        slug: "flink",
        dir: "apache-flink/apache-iceberg/v2.0.x",
        artifact: "lakecursor-flink-iceberg-2.0",
    },
    Reader {
        slug: "flink-2.1",
        dir: "apache-flink/apache-iceberg/v2.1.x",
        artifact: "lakecursor-flink-iceberg-2.1",
    },
    Reader {
        slug: "flink-2.2",
        dir: "apache-flink/apache-iceberg/v2.2.x",
        artifact: "lakecursor-flink-iceberg-2.2",
    },
    Reader {
        slug: "flink-2.3",
        dir: "apache-flink/apache-iceberg/v2.3.x",
        artifact: "lakecursor-flink-iceberg-2.3",
    },
    Reader {
        slug: "spark",
        dir: "apache-spark/apache-iceberg/v3.5.x",
        artifact: "lakecursor-spark-iceberg-3.5_2.12",
    },
    Reader {
        slug: "spark-4.1",
        dir: "apache-spark/apache-iceberg/v4.1.x",
        artifact: "lakecursor-spark-iceberg-4.1_2.13",
    },
    Reader {
        slug: "delta-spark-4.1",
        dir: "apache-spark/delta-lake/v4.1.x",
        artifact: "lakecursor-spark-delta-4.1_2.13",
    },
    Reader {
        slug: "hudi-flink",
        dir: "apache-flink/apache-hudi/v2.0.x",
        artifact: "lakecursor-flink-hudi-2.0",
    },
    Reader {
        slug: "hudi-flink-2.1",
        dir: "apache-flink/apache-hudi/v2.1.x",
        artifact: "lakecursor-flink-hudi-2.1",
    },
    Reader {
        slug: "hudi-spark",
        dir: "apache-spark/apache-hudi/v3.5.x",
        artifact: "lakecursor-spark-hudi-3.5_2.12",
    },
    Reader {
        slug: "hudi-spark-4.1",
        dir: "apache-spark/apache-hudi/v4.1.x",
        artifact: "lakecursor-spark-hudi-4.1_2.13",
    },
];

pub(crate) fn reader(slug: &str) -> Option<Reader> {
    READERS.into_iter().find(|r| r.slug == slug)
}

pub(crate) fn ci_matrix() -> Result<()> {
    let mut engines = READERS
        .iter()
        .map(|reader| {
            serde_json::json!({
                "engine": reader.slug,
                "pom": format!("{}/pom.xml", reader.dir),
            })
        })
        .collect::<Vec<_>>();
    engines.push(serde_json::json!({ "engine": "mixed" }));
    println!("{}", serde_json::to_string(&engines)?);
    Ok(())
}

fn maven(module: &str, cache: Option<&Path>) -> Command {
    let mut cmd = Command::new(env::var_os("LAKECURSOR_MAVEN").unwrap_or_else(|| "mvn".into()));
    cmd.args(["-B", "-ntp", "-e", "-f", &format!("{module}/pom.xml")]);
    if let Some(cache) = cache {
        cmd.arg(format!(
            "-Dmaven.repo.local={}",
            cache.join("repository").display()
        ));
    }
    cmd
}
// Maven Central occasionally responds with 429 or 5xx while resolving artifacts.
// Retry only resolution failures; compilation/test failures are returned immediately.
fn run_maven(cmd: &mut Command) -> Result<()> {
    let log = tempfile::NamedTempFile::new()?;
    cmd.arg("-l").arg(log.path());
    for attempt in 1..=3 {
        fs::write(log.path(), [])?;
        let status = cmd.status()?;
        let output = fs::read_to_string(log.path())?;
        print!("{output}");
        if status.success() {
            return Ok(());
        }
        let resolution = output.contains("Could not resolve dependencies")
            || output.contains("Could not collect dependencies")
            || output.contains("could not be resolved")
            || output.contains("Could not transfer artifact");
        let transient = [
            "429",
            "503",
            "502",
            "504",
            "Connection reset",
            "Read timed out",
        ]
        .iter()
        .any(|error| output.contains(error));
        if attempt == 3 || !resolution || !transient {
            anyhow::bail!("Maven exited with {status}");
        }
        if attempt == 1 {
            cmd.arg("-U");
        }
        eprintln!("Transient Maven dependency resolution failure, retrying ({attempt}/3)");
        std::thread::sleep(std::time::Duration::from_secs(5 * attempt));
    }
    unreachable!()
}

fn jar(module: &str, artifact: &str, docs: bool) -> Result<PathBuf> {
    let version = if Path::new("Cargo.toml").exists() {
        crate::release::version()?
    } else {
        let pom = fs::read_to_string(format!("{module}/pom.xml"))?;
        let doc = roxmltree::Document::parse(&pom)?;
        doc.root_element()
            .children()
            .find(|node| node.has_tag_name("version"))
            .and_then(|node| node.text())
            .context("Missing module version")?
            .to_owned()
    };
    let expected = format!(
        "{artifact}-{version}{}.jar",
        if docs { "-javadoc" } else { "" }
    );
    let mut jars = Vec::new();
    for file in fs::read_dir(format!("{module}/target"))? {
        let path = file?.path();
        let name = path.file_name().unwrap().to_string_lossy();
        if name == expected {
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
    ![
        "org/apache/",
        "io/grpc/",
        "io/delta/",
        "scala/",
        "com/google/protobuf/",
        "lakecursor/v1/",
    ]
    .iter()
    .any(|prefix| name.starts_with(prefix) || name.contains(&format!("/{prefix}")))
}

// CI uses the shared Maven cache; the local container retains per-engine caches.
pub fn package(native: bool) -> Result<()> {
    let mut files = Files::new();
    for Reader {
        slug: engine,
        dir,
        artifact,
    } in READERS
    {
        run_maven(
            maven(
                dir,
                (!native)
                    .then(|| Path::new("/cache").join(engine))
                    .as_deref(),
            )
            .arg("package"),
        )?;
        let runtime = jar(dir, artifact, false)?;
        let archive = zip::ZipArchive::new(File::open(&runtime)?)?;
        ensure!(
            archive.file_names().all(thin),
            "Unexpected bundled runtime dependency in {engine}"
        );
        for path in [runtime, jar(dir, artifact, true)?] {
            files.insert(
                path.file_name().unwrap().to_string_lossy().into_owned(),
                fs::read(path)?,
            );
        }
        files.insert(
            format!("{engine}.md"),
            fs::read(format!("{dir}/README.md"))?,
        );
    }
    run_maven(maven("java/grpc", (!native).then_some(Path::new("/cache/flink"))).arg("package"))?;
    let plugin = jar("java/grpc", "lakecursor-grpc", false)?;
    let classes = tempfile::tempdir()?;
    let hudi = reader("hudi-flink").context("Missing Hudi Flink reader")?;
    let runtime = jar(hudi.dir, hudi.artifact, false)?;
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
            .arg("io.transductive.lakecursor.TransportCheck")
            .arg(enabled.to_string())
            .run()?;
    }
    files.insert(
        plugin.file_name().unwrap().to_string_lossy().into_owned(),
        fs::read(plugin)?,
    );
    for file in ["lakecursor.proto", "SDK-v1.md", "reader-v1.jsonl"] {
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
    let destination = if native {
        Path::new("dist")
    } else {
        Path::new("/dist")
    };
    fs::create_dir_all(destination)?;
    let output = File::create(destination.join("lakecursor-sdk-v1.tar.gz"))?;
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

const URL: &str = "http://127.0.0.1:7878/lakecursor/";
fn ci_env(cmd: &mut Command, password: &Path) {
    cmd.env_remove("LAKECURSOR_BASIC_PASSWORD")
        .env_remove("LAKECURSOR_REPORT_ENDPOINT")
        .env_remove("LAKECURSOR_GRPC_JAR")
        .env("LAKECURSOR_BASIC_USER", "ci")
        .env("LAKECURSOR_BASIC_PASSWORD_FILE", password)
        .env("LAKECURSOR_URL", URL)
        .env("LAKECURSOR_BASE_PATH", "/lakecursor")
        .env("LAKECURSOR_DATABASE_URL", "memory")
        .env("SPARK_LOCAL_IP", "127.0.0.1");
}

// CI also exercises native Maven builds with the optional transport on a local table.
fn mixed(password: &Path) -> Result<()> {
    let dir = tempfile::Builder::new().prefix("mixed_").tempdir()?;
    let cache = env::var_os("RUNNER_TEMP")
        .map(PathBuf::from)
        .unwrap_or_else(env::temp_dir)
        .join("mixed");
    let mut build = maven("java/grpc", Some(&cache.join("grpc")));
    ci_env(&mut build, password);
    run_maven(build.arg("package"))?;
    let plugin = env::current_dir()?.join(jar("java/grpc", "lakecursor-grpc", false)?);
    let snapshots = env::var("LAKECURSOR_MIXED_SNAPSHOTS").unwrap_or_else(|_| "8".into());
    let pipeline = |engine: &str| -> Result<Command> {
        let mut cmd = maven(
            reader(engine).context("Unknown reader")?.dir,
            Some(&cache.join(engine)),
        );
        ci_env(&mut cmd, password);
        cmd.env("LAKECURSOR_GRPC_JAR", &plugin)
            .env("LAKECURSOR_REPORT_ENDPOINT", "grpc://127.0.0.1:50051");
        cmd.args(["-Psmoke", "-Dit.test=MixedReadersIT"])
            .arg(format!("-Dlakecursor.mixed={}", dir.path().display()))
            .arg(format!("-Dlakecursor.url={URL}"))
            .arg(format!("-Dlakecursor.snapshots={snapshots}"))
            .arg("verify");
        Ok(cmd)
    };
    let mut spark_command = pipeline("spark")?;
    let spark = std::thread::spawn(move || run_maven(&mut spark_command));
    let flink = run_maven(&mut pipeline("flink")?);
    if flink.is_err() {
        for signal in ["stop", "ready"] {
            let _ = File::create(dir.path().join(signal));
        }
    }
    let spark_result = spark
        .join()
        .map_err(|_| anyhow::anyhow!("Spark reporting test worker panicked"))?;
    flink?;
    spark_result
}

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub fn ci() -> Result<()> {
    let engine = env::var("LAKECURSOR_SMOKE_ENGINE").context("Set LAKECURSOR_SMOKE_ENGINE")?;
    ensure!(
        reader(&engine).is_some() || engine == "mixed",
        "Unsupported engine"
    );
    let mut secret = tempfile::NamedTempFile::new()?;
    let password = STANDARD.encode(rand::random::<[u8; 24]>());
    secret.write_all(password.as_bytes())?;
    let binary = env::var_os("LAKECURSOR_TEST_SERVER")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new("bin").join(format!("lakecursor{}", env::consts::EXE_SUFFIX)));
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
        return mixed(secret.path());
    }
    let mut cmd = maven(reader(&engine).context("Unknown reader")?.dir, None);
    ci_env(&mut cmd, secret.path());
    run_maven(cmd.args(["-Psmoke", "verify"]))
}

#[test]
fn rejects_bundled_runtimes_and_transports() {
    assert!(thin("io/transductive/lakecursor/LakecursorSpark.class"));
    for name in [
        "io/delta/tables/DeltaTable.class",
        "scala/Option.class",
        "org/apache/iceberg/Table.class",
        "org/apache/flink/Source.class",
        "io/grpc/Channel.class",
        "shade/com/google/protobuf/Any.class",
        "lakecursor/v1/Event.class",
    ] {
        assert!(!thin(name));
    }
}
