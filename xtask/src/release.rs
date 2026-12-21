use crate::{Container, Run, SDK, SITE, docker, java, wait_ready};
use anyhow::{Context, Result, ensure};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    env,
    fs::{self, File},
    io::{self, Read},
    process::{Command, Stdio},
};

const IMAGE: &str = "dist/lakecursor-linux-amd64.tar.gz";
const SUMS: &str = "dist/SHA256SUMS";
const ARCHIVES: [&str; 3] = [IMAGE, SDK, SITE];

fn image_names(root: &std::path::Path) -> Result<Vec<String>> {
    let mut names = vec!["lakecursor".to_owned()];
    for engine in ["flink", "spark"] {
        let pom = fs::read_to_string(
            root.join(java::reader(engine).context("Missing pipeline reader")?.dir)
                .join("pom.xml"),
        )?;
        let doc = roxmltree::Document::parse(&pom)?;
        let property = format!("{engine}.version");
        let version = doc
            .descendants()
            .find(|n| n.has_tag_name(property.as_str()))
            .and_then(|n| n.text())
            .context("Missing engine version")?;
        names.push(format!("lakecursor-{engine}-{version}"));
    }
    Ok(names)
}

// The workflow publishes manifest lists only after both native smoke jobs succeed.
pub fn images(publish: bool) -> Result<()> {
    ensure!(
        env::var("GITHUB_REPOSITORY").as_deref() == Ok("Transductive/lakecursor")
            && env::var("GITHUB_REF").as_deref() == Ok("refs/heads/main"),
        "Run the image workflow on Transductive/lakecursor main"
    );
    let sha = env::var("GITHUB_SHA")?;
    ensure!(
        Command::new("git").args(["rev-parse", "HEAD"]).read()? == sha,
        "Unexpected checkout"
    );
    for name in image_names(&env::current_dir()?)? {
        let repo = format!("ghcr.io/transductive/{name}");
        let revision = format!("{repo}:sha-{sha}");
        if publish {
            docker(&[
                "buildx",
                "imagetools",
                "create",
                "--tag",
                &revision,
                "--tag",
                &format!("{repo}:latest"),
                &format!("{revision}-amd64"),
                &format!("{revision}-arm64"),
            ])
            .run()?;
        } else {
            let local = format!("{name}:local");
            let arch =
                docker(&["image", "inspect", "--format", "{{.Architecture}}", &local]).read()?;
            ensure!(
                matches!(arch.as_str(), "amd64" | "arm64"),
                "Unexpected platform"
            );
            let tag = format!("{revision}-{arch}");
            docker(&["tag", &local, &tag]).run()?;
            // GHCR can briefly reject the manifest after accepting its layers.
            // Reuse the smoke-tested local image and the same architecture tag.
            for attempt in 1..=3 {
                let result = docker(&["push", "--platform", &format!("linux/{arch}"), &tag]).run();
                if result.is_ok() || attempt == 3 {
                    result?;
                    break;
                }
                eprintln!("Retrying upload of {tag} after attempt {attempt}");
                std::thread::sleep(std::time::Duration::from_secs(5 * attempt));
            }
        }
    }
    Ok(())
}

#[test]
fn reader_artifacts_match_engine_lines() -> Result<()> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    for reader in java::READERS {
        let mut parts = reader.dir.split('/');
        let engine = parts.next().unwrap().strip_prefix("apache-").unwrap();
        let format = parts.next().unwrap().strip_prefix("apache-").unwrap();
        let line = parts.next().unwrap().strip_prefix('v').unwrap();
        let pom = fs::read_to_string(root.join(reader.dir).join("pom.xml"))?;
        let doc = roxmltree::Document::parse(&pom)?;
        let property = format!("{engine}.version");
        let version = doc
            .descendants()
            .find(|n| n.has_tag_name(property.as_str()))
            .and_then(|n| n.text())
            .context("Missing engine version")?;
        ensure!(
            version.starts_with(&format!("{line}.")),
            "{} must match {version}",
            reader.dir
        );
        let mut expected = format!("lakecursor-{engine}-{format}-{line}");
        if engine == "spark" {
            let scala = doc
                .descendants()
                .filter(|n| n.has_tag_name("artifactId"))
                .filter_map(|n| n.text())
                .find_map(|s| s.strip_prefix("spark-sql_"))
                .context("Missing Spark SQL binary version")?;
            expected.push('_');
            expected.push_str(scala);
        }
        assert_eq!(reader.artifact, expected);
    }
    Ok(())
}

#[test]
fn public_compose_has_matching_images_and_no_local_builds() -> Result<()> {
    let public = include_str!("../../compose.yaml");
    let local = include_str!("../../compose.build.yaml");
    let mut revision = None;
    for name in image_names(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .as_path(),
    )? {
        let image = format!("image: ghcr.io/transductive/{name}:sha-");
        let sha = public
            .lines()
            .find_map(|line| line.trim().strip_prefix(&image))
            .with_context(|| format!("Missing {image}"))?;
        ensure!(
            sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()),
            "Pin {name} to the full commit SHA"
        );
        ensure!(
            *revision.get_or_insert(sha) == sha,
            "All three images must come from the same commit"
        );
        let image = format!("image: {name}:local");
        ensure!(
            local.lines().any(|line| line.trim() == image),
            "Missing {image}"
        );
    }
    let simulator = format!(
        "ghcr.io/transductive/lakecursor:sha-{} --demo",
        revision.context("Missing service revision")?
    );
    for (file, guide) in [
        ("README.md", include_str!("../../README.md")),
        (
            "docs/getting-started.md",
            include_str!("../../docs/getting-started.md"),
        ),
    ] {
        ensure!(
            guide.contains(&simulator),
            "Update the simulator image in {file} to match compose.yaml"
        );
    }
    for line in public.lines().map(str::trim) {
        ensure!(
            !line.starts_with("build:")
                && !line.starts_with("include:")
                && line != "pull_policy: never",
            "The public Compose file must run without a checkout"
        );
    }
    Ok(())
}

fn pom(module: &str, version: &str, artifact: Option<&str>) -> Result<()> {
    let text = fs::read_to_string(format!("{module}/pom.xml"))?;
    let doc = roxmltree::Document::parse(&text)?;
    let project = doc.root_element();
    if let Some(id) = artifact {
        ensure!(
            project
                .children()
                .find(|n| n.has_tag_name("artifactId"))
                .and_then(|n| n.text())
                == Some(id),
            "{module}/pom.xml must produce {id}"
        );
    }
    let check = |node: roxmltree::Node| {
        node.children()
            .find(|n| n.has_tag_name("version"))
            .and_then(|v| v.text())
            == Some(version)
    };
    ensure!(
        check(project)
            && (artifact.is_none()
                || project
                    .children()
                    .find(|n| n.has_tag_name("parent"))
                    .is_some_and(check)),
        "{module}/pom.xml must match {version}"
    );
    Ok(())
}

pub fn version() -> Result<String> {
    let manifest = fs::read_to_string("Cargo.toml")?.parse::<toml::Table>()?;
    let v = manifest["package"]["version"]
        .as_str()
        .context("Missing version")?;
    ensure!(
        v.split('.').count() == 3
            && v.split('.')
                .all(|n| !n.is_empty() && n.bytes().all(|c| c.is_ascii_digit())),
        "Expected a numeric release version"
    );
    let lock = fs::read_to_string("Cargo.lock")?.parse::<toml::Table>()?;
    ensure!(
        lock["package"]
            .as_array()
            .context("Missing lockfile packages")?
            .iter()
            .any(|p| p["name"].as_str() == Some("lakecursor") && p["version"].as_str() == Some(v)),
        "Update Cargo.lock"
    );
    for reader in java::READERS {
        pom(reader.dir, v, Some(reader.artifact))?;
    }
    for module in ["java", "java/grpc"] {
        pom(module, v, None)?;
    }
    if env::var("GITHUB_REF_TYPE").as_deref() == Ok("tag") {
        ensure!(
            env::var("GITHUB_REF_NAME")? == format!("v{v}"),
            "Expected release tag v{v}"
        );
    }
    println!("Verified Lakecursor {v} in Cargo, the lockfile and all Maven modules");
    Ok(v.to_owned())
}

pub type Files = BTreeMap<String, Vec<u8>>;
pub fn checksums(files: &Files) -> String {
    files
        .iter()
        .map(|(name, data)| format!("{:x}  {name}\n", Sha256::digest(data)))
        .collect()
}
pub fn sdk(v: &str) -> Result<Files> {
    let mut files = Files::new();
    for entry in tar::Archive::new(GzDecoder::new(File::open(SDK)?)).entries()? {
        let mut entry = entry?;
        let name = entry
            .path()?
            .to_str()
            .context("Invalid SDK filename")?
            .to_string();
        ensure!(
            !name.contains(['/', '\\']) && entry.header().entry_type().is_file(),
            "Invalid SDK member {name}"
        );
        let mut data = Vec::new();
        entry.read_to_end(&mut data)?;
        ensure!(
            !data.is_empty() && files.insert(name.clone(), data).is_none(),
            "Empty or duplicate {name}"
        );
    }
    let mut expected = vec![format!("lakecursor-grpc-{v}.jar")];
    for reader in java::READERS {
        for suffix in ["", "-javadoc"] {
            expected.push(format!("{}-{v}{suffix}.jar", reader.artifact));
        }
    }
    expected.sort();
    ensure!(
        files
            .keys()
            .filter(|n| n.ends_with(".jar"))
            .eq(expected.iter()),
        "Unexpected or missing SDK JARs for {v}"
    );
    for file in [
        "LICENSE",
        "NOTICE",
        "JAVA-DEPENDENCIES.txt",
        "Protobuf.txt",
        "Animal-Sniffer.txt",
        "Apache-2.0.txt",
    ] {
        ensure!(files.contains_key(file), "Missing SDK notice {file}");
    }
    let sums = files
        .remove("SHA256SUMS")
        .context("Missing SDK checksums")?;
    ensure!(
        sums == checksums(&files).as_bytes(),
        "SDK checksums do not match"
    );
    println!("Verified reader JARs, Javadocs, optional gRPC and SDK checksums");
    Ok(files)
}
fn archive_sums() -> Result<String> {
    let mut sums = String::new();
    for path in ARCHIVES {
        let mut hash = Sha256::new();
        io::copy(&mut File::open(path)?, &mut hash)?;
        sums += &format!(
            "{:x}  {}\n",
            hash.finalize(),
            path.trim_start_matches("dist/")
        );
    }
    Ok(sums)
}

pub fn bundle() -> Result<()> {
    let v = version()?;
    sdk(&v)?;
    let mut site = zip::ZipArchive::new(File::open(SITE)?)?;
    site.by_name("index.html")?;
    for i in 0..site.len() {
        io::copy(&mut site.by_index(i)?, &mut io::sink())?;
    }
    let image = format!("lakecursor:v{v}");
    let revision = Command::new("git").args(["rev-parse", "HEAD"]).read()?;
    docker(&[
        "build",
        "--platform",
        "linux/amd64",
        "--label",
        &format!("org.opencontainers.image.revision={revision}"),
        "-t",
        &image,
        ".",
    ])
    .run()?;
    ensure!(
        docker(&["run", "--rm", &image, "--version"]).read()? == format!("lakecursor {v}"),
        "Wrong image version"
    );
    {
        let server = Container::start(&["-p", "127.0.0.1::7878", &image])?;
        let address = docker(&["port", &server.0, "7878/tcp"]).read()?;
        wait_ready(|| {
            ureq::get(format!("http://{address}/healthz"))
                .call()
                .is_ok_and(|r| r.status() == 200)
        })?;
    }
    let tmp = tempfile::NamedTempFile::new_in("dist")?;
    let mut gzip = GzEncoder::new(tmp, Compression::fast());
    let mut save = docker(&["save", &image]).stdout(Stdio::piped()).spawn()?;
    let copy = io::copy(&mut save.stdout.take().unwrap(), &mut gzip);
    ensure!(save.wait()?.success(), "Docker image export failed");
    copy?;
    gzip.finish()?.persist(IMAGE)?;
    fs::write(SUMS, archive_sums()?)?;
    println!("Lakecursor v{v} archives and checksums ready in dist");
    Ok(())
}

pub fn publish() -> Result<()> {
    let tag = format!("v{}", version()?);
    ensure!(
        env::var("GITHUB_REF_TYPE").as_deref() == Ok("tag")
            && env::var("GITHUB_REPOSITORY").as_deref() == Ok("Transductive/lakecursor"),
        "Requires a Lakecursor release tag"
    );
    Command::new("git")
        .args(["merge-base", "--is-ancestor", "HEAD", "origin/main"])
        .run()?;
    ensure!(
        Command::new("gh")
            .args([
                "repo",
                "view",
                "--json",
                "visibility",
                "--jq",
                ".visibility"
            ])
            .read()?
            == "PUBLIC",
        "Expected a public repository"
    );
    ensure!(
        fs::read_to_string(SUMS)? == archive_sums()?,
        "Release checksums do not match"
    );
    let changelog = fs::read_to_string("CHANGELOG.md")?;
    let heading = format!("## {}\n", &tag[1..]);
    let (_, section) = changelog
        .split_once(&heading)
        .context("Missing changelog entry for tag")?;
    let notes = section.split("\n## ").next().unwrap().trim();
    ensure!(!notes.is_empty(), "Empty release notes");
    fs::create_dir_all("target")?;
    fs::write("target/release-notes.md", notes)?;
    Command::new("gh")
        .args(["release", "create", &tag])
        .args(ARCHIVES)
        .args([
            SUMS,
            "--verify-tag",
            "--notes-file",
            "target/release-notes.md",
            "--title",
            &format!("Lakecursor {tag}"),
        ])
        .run()
}
