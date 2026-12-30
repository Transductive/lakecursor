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
    let release = env::var("GITHUB_REF_TYPE").as_deref() == Ok("tag");
    let version_tag = format!("v{}", version()?);
    let reference = env::var("GITHUB_REF")?;
    ensure!(
        env::var("GITHUB_REPOSITORY").as_deref() == Ok("Transductive/lakecursor")
            && (reference == "refs/heads/main"
                || (release && reference == format!("refs/tags/{version_tag}"))),
        "Run the image workflow on Transductive/lakecursor main or a version tag"
    );
    let sha = Command::new("git").args(["rev-parse", "HEAD"]).read()?;
    let expected = Command::new("git")
        .args([
            "rev-parse",
            &format!("{}^{{commit}}", env::var("GITHUB_SHA")?),
        ])
        .read()?;
    ensure!(sha == expected, "Unexpected checkout");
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
                &format!("{revision}-amd64"),
                &format!("{revision}-arm64"),
            ])
            .run()?;
        } else {
            let local = format!("{name}:local");
            ensure!(
                docker(&[
                    "image",
                    "inspect",
                    "--format",
                    "{{index .Config.Labels \"org.opencontainers.image.revision\"}}",
                    &local
                ])
                .read()?
                    == sha,
                "Image was not built from the tested commit"
            );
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

/// Only a tagged release promotes the candidate tested through public Compose.
pub fn promote() -> Result<()> {
    let version = format!("v{}", version()?);
    ensure!(
        env::var("GITHUB_REPOSITORY").as_deref() == Ok("Transductive/lakecursor")
            && env::var("GITHUB_REF").as_deref() == Ok(&format!("refs/tags/{version}")),
        "Promotion requires a Lakecursor release tag"
    );
    let revision = Command::new("git").args(["rev-parse", "HEAD"]).read()?;
    for name in image_names(&env::current_dir()?)? {
        let repo = format!("ghcr.io/transductive/{name}");
        docker(&[
            "buildx",
            "imagetools",
            "create",
            "--tag",
            &format!("{repo}:{version}"),
            "--tag",
            &format!("{repo}:latest"),
            &format!("{repo}:sha-{revision}"),
        ])
        .run()?;
    }
    Ok(())
}

fn numeric_version(version: &str) -> bool {
    version.split('.').count() == 3
        && version
            .split('.')
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
}

// The x belongs to the source directory only. An implementation that actually
// needs a specific patch gets its own fully qualified artifact ID.
fn artifact_line<'a>(directory: &'a str, version: &str) -> Result<&'a str> {
    let line = directory
        .strip_prefix('v')
        .context("Expected a v-prefixed engine line")?;
    ensure!(
        numeric_version(version),
        "Expected a pinned engine version, got {version}"
    );
    if let Some(shared) = line.strip_suffix(".x") {
        let (major_minor, _) = version.rsplit_once('.').context("Missing engine patch")?;
        ensure!(
            shared == major_minor,
            "{directory} does not cover {version}"
        );
        Ok(shared)
    } else {
        ensure!(line == version, "{directory} must pin {version}");
        Ok(line)
    }
}

#[test]
fn shared_and_patch_specific_artifacts() -> Result<()> {
    assert_eq!(artifact_line("v4.1.x", "4.1.1")?, "4.1");
    assert_eq!(artifact_line("v4.1.x", "4.1.4")?, "4.1");
    assert_eq!(artifact_line("v2.1.3", "2.1.3")?, "2.1.3");
    assert!(artifact_line("v2.1.3", "2.1.4").is_err());
    assert!(artifact_line("v4.1.x", "4.10.0").is_err());
    assert!(artifact_line("v4.1.x", "4.1.x").is_err());
    assert!(artifact_line("v4.1", "4.1.4").is_err());
    Ok(())
}

fn reader_artifact(module: &str, project: roxmltree::Node<'_, '_>) -> Result<String> {
    let mut parts = module.split('/');
    let mut component = || {
        parts
            .next()
            .and_then(|s| s.strip_prefix("apache-"))
            .context("Expected apache-<name>")
    };
    let engine = component()?;
    let format = component()?;
    let directory = parts.next().context("Missing engine directory")?;
    ensure!(parts.next().is_none(), "Unexpected reader path {module}");
    let property = format!("{engine}.version");
    let version = project
        .descendants()
        .find(|n| n.has_tag_name(property.as_str()))
        .and_then(|n| n.text())
        .context("Missing engine version")?;
    let line = artifact_line(directory, version)?;
    let mut expected = format!("lakecursor-{engine}-{format}-{line}");
    if engine == "spark" {
        let scala = project
            .descendants()
            .filter(|n| n.has_tag_name("artifactId"))
            .filter_map(|n| n.text())
            .find_map(|s| s.strip_prefix("spark-sql_"))
            .context("Missing Spark SQL binary version")?;
        expected.push('_');
        expected.push_str(scala);
    }
    Ok(expected)
}

#[test]
fn reader_artifacts_match_engine_lines() -> Result<()> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    for reader in java::READERS {
        let pom = fs::read_to_string(root.join(reader.dir).join("pom.xml"))?;
        let doc = roxmltree::Document::parse(&pom)?;
        assert_eq!(
            reader.artifact,
            reader_artifact(reader.dir, doc.root_element())?
        );
    }
    Ok(())
}

#[test]
fn public_compose_has_matching_images_and_no_local_builds() -> Result<()> {
    let public = include_str!("../../compose.yaml");
    let local = include_str!("../../compose.build.yaml");
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let manifest = fs::read_to_string(root.join("Cargo.toml"))?.parse::<toml::Table>()?;
    let version = manifest["package"]["version"]
        .as_str()
        .context("Missing version")?;
    for name in image_names(&root)? {
        // The standalone file follows the last published release. The first
        // release after v0.0.2 must pin the new Flink image alongside the SDK.
        let published = match (version, name.as_str()) {
            ("0.0.2", "lakecursor-flink-2.0.2") => "lakecursor-flink-1.20.6",
            (_, name) => name,
        };
        let image = format!(
            "image: ghcr.io/transductive/{published}:${{LAKECURSOR_IMAGE_TAG:-v{version}}}"
        );
        ensure!(
            public.lines().any(|line| line.trim() == image),
            "Missing release image {image}"
        );
        let image = format!("image: {name}:local");
        ensure!(
            local.lines().any(|line| line.trim() == image),
            "Missing {image}"
        );
    }
    let simulator = format!("ghcr.io/transductive/lakecursor:v{version} --demo");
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
        let expected = reader_artifact(module, project)?;
        ensure!(id == expected, "{module} must use artifact ID {expected}");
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
    ensure!(numeric_version(v), "Expected a numeric release version");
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

pub fn bundle(published: bool) -> Result<()> {
    let v = version()?;
    sdk(&v)?;
    let mut site = zip::ZipArchive::new(File::open(SITE)?)?;
    site.by_name("index.html")?;
    for i in 0..site.len() {
        io::copy(&mut site.by_index(i)?, &mut io::sink())?;
    }
    let image = format!("lakecursor:v{v}");
    let revision = Command::new("git").args(["rev-parse", "HEAD"]).read()?;
    if published {
        let source = format!("ghcr.io/transductive/lakecursor:sha-{revision}");
        docker(&["pull", "--platform", "linux/amd64", &source]).run()?;
        docker(&["tag", &source, &image]).run()?;
        ensure!(
            docker(&[
                "image",
                "inspect",
                "--format",
                "{{index .Config.Labels \"org.opencontainers.image.revision\"}}",
                &image
            ])
            .read()?
                == revision,
            "Published image provenance mismatch"
        );
    } else {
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
    }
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
    let mut save = docker(&["save", "--platform", "linux/amd64", &image])
        .stdout(Stdio::piped())
        .spawn()?;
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
