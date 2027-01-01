use crate::{Run, SDK, SITE, docker, java, release};
use anyhow::{Context, Result, bail, ensure};
use percent_encoding::percent_decode_str;
use regex::Regex;
use scraper::{Html, Selector};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    env,
    fs::{self, File},
    io::{self, Cursor},
    path::{Component, Path, PathBuf},
    process::Command,
};
use walkdir::WalkDir;
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

const BASE: &str = "https://transductive.github.io/lakecursor/";
const REPO: &str = "https://github.com/Transductive/lakecursor/blob/main/";
const FILES: [&str; 4] = [
    "compose.yaml",
    "proto/lakecursor.proto",
    "proto/reader-v1.jsonl",
    "deploy/lakecursor.conf",
];
const OUT: &str = "dist/site";
type Guide = (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
);
#[rustfmt::skip]
const GUIDES:&[Guide]=&[
    ("Start here", "getting-started", "Your First Reader", "Run the simulator, then connect streaming jobs on Iceberg, Delta Lake or Hudi.", "docs/getting-started.md"),
    ("Start here", "streaming-cursors", "Streaming Cursors", "Identify the snapshot history a reader needs to recover after compaction.", "docs/streaming-cursors.md"),
    ("Start here", "readers", "Reading the Graph", "Trace a branch, cross a compaction and compare both lag measurements.", "docs/readers.md"),
    ("Iceberg", "flink", "Iceberg on Flink 2.0", "Follow split assignments and completed plans across parallel workers.", "apache-flink/apache-iceberg/v2.0.x/README.md"),
    ("Iceberg", "flink-2.1", "Iceberg on Flink 2.1", "Follow split assignments and completed plans across parallel workers.", "apache-flink/apache-iceberg/v2.1.x/README.md"),
    ("Iceberg", "flink-2.2", "Iceberg on Flink 2.2", "Follow split assignments and completed plans across parallel workers.", "apache-flink/apache-iceberg/v2.2.x/README.md"),
    ("Iceberg", "flink-2.3", "Iceberg on Flink 2.3", "Follow split assignments and completed plans across parallel workers.", "apache-flink/apache-iceberg/v2.3.x/README.md"),
    ("Iceberg", "spark", "Iceberg on Spark 3.5", "Read micro-batch offsets and attach a listener to an existing query.", "apache-spark/apache-iceberg/v3.5.x/README.md"),
    ("Iceberg", "spark-4.1", "Iceberg on Spark 4.1", "Track snapshot progress across a streaming upsert with Scala 2.13.", "apache-spark/apache-iceberg/v4.1.x/README.md"),
    ("Delta Lake", "delta-spark-4.1", "Delta Lake on Spark 4.1", "Track complete change feed versions and optional durable checkpoints.", "apache-spark/delta-lake/v4.1.x/README.md"),
    ("Hudi", "hudi-spark", "Hudi on Spark 3.5", "Track a named streaming query through completed writes on a Hudi table.", "apache-spark/apache-hudi/v3.5.x/README.md"),
    ("Hudi", "hudi-spark-4.1", "Hudi on Spark 4.1", "Follow a Hudi completion timeline with Spark 4.1.1 and Scala 2.13.", "apache-spark/apache-hudi/v4.1.x/README.md"),
    ("Hudi", "hudi-flink", "Hudi on Flink 2.0", "Wrap a Hudi Source V2 and follow split acknowledgements across workers.", "apache-flink/apache-hudi/v2.0.x/README.md"),
    ("Hudi", "hudi-flink-2.1", "Hudi on Flink 2.1", "Wrap a Hudi Source V2 and follow split acknowledgements across workers.", "apache-flink/apache-hudi/v2.1.x/README.md"),
    ("Integrations", "kafka", "Kafka consumer groups", "Poll Kafka-compatible brokers and observe committed offset lag.", "docs/kafka.md"),
    ("Integrations", "protocol", "Custom readers", "Report discoveries and progress from another engine.", "docs/protocol.md"),
    ("Operations", "deployment", "Deployment", "Configure Basic Auth, gateway paths and HTTP forward proxies.", "deploy/README.md"),
    ("Operations", "storage", "Storage and eviction", "Set a retention budget and find out how much history remains.", "docs/storage.md"),
    ("Operations", "observability", "OpenTelemetry", "Compare consumer lag in Grafana across Iceberg snapshots, logical bytes and Kafka offsets.", "docs/observability.md"),
    ("Operations", "testing", "Tests and benchmarks", "Reproduce the five-reader run and the 10,000-reader memory benchmark.", "docs/testing.md"),
    ("Reference", "api", "API Reference", "Browse the generated Java APIs and the reporting protocol.", "site/content/docs/api.md"),
    ("Reference", "sdk", "Reader SDK v1", "Check event types, required fields and retry behavior.", "proto/SDK-v1.md"),
    ("Reference", "development", "Development", "Build the components and verify changes locally.", "site/content/docs/development.md"),
];

/// Default to the archived site. An explicit refresh renders main with the
/// matching release's SDK, including its Javadocs.
pub fn from_release() -> Result<()> {
    ensure!(
        env::var("GITHUB_REPOSITORY").as_deref() == Ok("Transductive/lakecursor")
            && env::var("GITHUB_REF").as_deref() == Ok("refs/heads/main"),
        "Release guide deployment requires the trusted main branch"
    );
    let tag = env::var("LAKECURSOR_GUIDE_TAG")?;
    let version = tag.strip_prefix('v').context("Expected a release tag")?;
    ensure!(
        version.split('.').count() == 3
            && version
                .split('.')
                .all(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())),
        "Invalid release tag"
    );
    let refresh = env::var("LAKECURSOR_REFRESH_GUIDE").as_deref() == Ok("true");
    let asset = if refresh {
        ensure!(
            version == release::version()?,
            "Guide refresh requires the SDK version on main"
        );
        "lakecursor-sdk-v1.tar.gz"
    } else {
        "lakecursor-site.zip"
    };
    let download = tempfile::tempdir()?;
    Command::new("gh")
        .args([
            "release",
            "download",
            &tag,
            "--repo",
            "Transductive/lakecursor",
            "--pattern",
            asset,
            "--pattern",
            "SHA256SUMS",
            "--dir",
        ])
        .arg(download.path())
        .run()?;
    let checksum = format!(
        "{:x}  {asset}",
        Sha256::digest(fs::read(download.path().join(asset))?)
    );
    ensure!(
        fs::read_to_string(download.path().join("SHA256SUMS"))?
            .lines()
            .any(|line| line == checksum),
        "Release checksum mismatch for {asset}"
    );
    ensure!(
        !Path::new(OUT).exists(),
        "Expected an empty Pages deployment workspace"
    );
    if refresh {
        fs::create_dir("dist")?;
        fs::copy(download.path().join(asset), SDK)?;
        return build(false);
    }
    let mut zip = ZipArchive::new(File::open(download.path().join(asset))?)?;
    zip.by_name("index.html")?;
    zip.extract(OUT)?;
    Ok(())
}

fn resolve(parent: &Path, url: &str) -> Result<PathBuf> {
    let mut result = parent.to_path_buf();
    ensure!(!url.contains('\\'), "Invalid path {url}");
    for part in Path::new(url).components() {
        match part {
            Component::CurDir => (),
            Component::Normal(name) => result.push(name),
            Component::ParentDir if result.pop() => (),
            _ => bail!("Path escapes site: {url}"),
        }
    }
    Ok(result)
}
fn link(file: &str, url: &str) -> Result<String> {
    if url.starts_with('#') || ["https:", "http:", "@/"].iter().any(|s| url.starts_with(s)) {
        return Ok(url.into());
    }
    if url.starts_with("api/") || url.starts_with("files/") {
        return Ok(format!("{BASE}{url}"));
    }
    let path = resolve(Path::new(file).parent().unwrap(), url)?;
    if let Some(g) = GUIDES.iter().find(|g| Path::new(g.4) == path) {
        return Ok(format!("@/docs/{}.md", g.1));
    }
    ensure!(path.is_file(), "Missing link from {file} to {url}");
    if let Ok(asset) = path.strip_prefix("site/static") {
        return Ok(format!(
            "{BASE}{}",
            asset.to_string_lossy().replace('\\', "/")
        ));
    }
    if FILES.iter().any(|f| Path::new(f) == path) {
        return Ok(format!(
            "{BASE}files/{}",
            path.file_name().unwrap().to_string_lossy()
        ));
    }
    Ok(format!(
        "{REPO}{}",
        path.display().to_string().replace('\\', "/")
    ))
}
fn guides(root: &Path) -> Result<()> {
    let links = Regex::new(r"\]\(([^)]+)\)")?;
    let mut last = "";
    for (index, &(category, slug, title, intro, file)) in GUIDES.iter().enumerate() {
        let text = fs::read_to_string(file)?;
        let (_, body) = text.split_once('\n').context("Missing Markdown title")?;
        let mut page = format!(
            "+++\ntitle = {title:?}\ndescription = {intro:?}\nweight = {}\n[extra]\ncategory = {category:?}\nfirst = {}\napi = {:?}\n+++\n",
            index + 1,
            last != category,
            java::reader(slug).map_or("", |reader| reader.slug)
        );
        let mut start = 0;
        for cap in links.captures_iter(body) {
            let url = cap.get(1).unwrap();
            page.push_str(&body[start..url.start()]);
            page.push_str(&link(file, url.as_str())?);
            start = url.end();
        }
        page.push_str(&body[start..]);
        fs::write(root.join(format!("content/docs/{slug}.md")), page)?;
        last = category;
    }
    Ok(())
}

fn api_docs(out: &Path) -> Result<()> {
    let version = release::version()?;
    let files = release::sdk(&version)?;
    let theme = fs::read_to_string("site/javadoc.css")?;
    for reader in java::READERS {
        let root = out.join("api").join(reader.slug);
        let jar = &files[&format!("{}-{version}-javadoc.jar", reader.artifact)];
        let mut docs = ZipArchive::new(Cursor::new(jar))?;
        for i in 0..docs.len() {
            let mut entry = docs.by_index(i)?;
            let path = entry.enclosed_name().context("Invalid Javadoc path")?;
            if entry.is_dir() || path.starts_with("META-INF") {
                continue;
            }
            let target = root.join(path);
            fs::create_dir_all(target.parent().unwrap())?;
            io::copy(&mut entry, &mut File::create(target)?)?;
        }
        // JDK 17 emits a top-level stylesheet. Newer Javadoc uses resource-files.
        let (stylesheet, prefix) = if root.join("resource-files/stylesheet.css").is_file() {
            (root.join("resource-files/stylesheet.css"), "../../..")
        } else {
            (root.join("stylesheet.css"), "../..")
        };
        let generated = fs::read_to_string(&stylesheet)?;
        fs::write(
            stylesheet,
            format!("@import url('{prefix}/fonts.css');\n{generated}\n{theme}"),
        )?;
    }
    Ok(())
}

fn check(out: &Path) -> Result<()> {
    let mut pages = HashMap::new();
    let selector = Selector::parse("[id], [href], [src]").unwrap();
    for entry in WalkDir::new(out) {
        let entry = entry?;
        let page = entry.path().strip_prefix(out)?;
        if !page.extension().is_some_and(|s| s == "html") {
            continue;
        }
        let mut html = fs::read_to_string(entry.path())?;
        if !page.starts_with("api") {
            let depth = page.parent().unwrap().components().count();
            let prefix = if depth == 0 {
                "./".into()
            } else {
                "../".repeat(depth)
            };
            html = html.replace(BASE, &prefix);
            fs::write(entry.path(), &html)?;
        }
        let mut ids = HashSet::new();
        let mut urls = Vec::new();
        for element in Html::parse_document(&html).select(&selector) {
            if let Some(id) = element.attr("id") {
                ids.insert(id.to_owned());
            }
            for attr in ["href", "src"] {
                if let Some(value) = element.attr(attr) {
                    urls.push(value.to_owned());
                }
            }
        }
        pages.insert(page.to_path_buf(), (ids, urls));
    }
    let scheme = Regex::new(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")?;
    for (page, (_, urls)) in &pages {
        for url in urls {
            if scheme.is_match(url) {
                continue;
            }
            let (path, fragment) = url.split_once('#').unwrap_or((url, ""));
            let path = percent_decode_str(path.split('?').next().unwrap()).decode_utf8()?;
            let mut target = if path.is_empty() {
                page.clone()
            } else {
                resolve(page.parent().unwrap(), &path)?
            };
            if out.join(&target).is_dir() {
                target.push("index.html");
            }
            ensure!(
                out.join(&target).is_file(),
                "Missing local asset on {}: {url}",
                page.display()
            );
            if !fragment.is_empty()
                && let Some((ids, _)) = pages.get(&target)
            {
                ensure!(
                    ids.contains(percent_decode_str(fragment).decode_utf8()?.as_ref()),
                    "Missing fragment on {}: {url}",
                    page.display()
                );
            }
        }
    }
    println!(
        "Verified {} HTML pages including {} Java APIs",
        pages.len(),
        java::READERS.len()
    );
    Ok(())
}
pub fn build(serve: bool) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("site");
    for entry in WalkDir::new("site")
        .into_iter()
        .filter_entry(|e| e.file_name() != "public")
    {
        let entry = entry?;
        let target = source.join(entry.path().strip_prefix("site")?);
        if entry.file_type().is_dir() {
            fs::create_dir_all(target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    guides(&source)?;
    let out = env::current_dir()?.join(OUT);
    Command::new("zola")
        .current_dir(source)
        .args(["build", "--output-dir"])
        .arg(&out)
        .arg("--force")
        .run()?;
    fs::create_dir_all(out.join("files"))?;
    for file in FILES {
        fs::copy(
            file,
            out.join("files").join(Path::new(file).file_name().unwrap()),
        )?;
    }
    for file in ["LICENSE", "NOTICE"] {
        fs::copy(file, out.join(file))?;
    }
    File::create(out.join(".nojekyll"))?;
    api_docs(&out)?;
    check(&out)?;
    let mut zip = ZipWriter::new(File::create(SITE)?);
    for entry in WalkDir::new(&out).sort_by_file_name() {
        let entry = entry?;
        if !entry.file_type().is_file() {
            continue;
        }
        let name = entry
            .path()
            .strip_prefix(&out)?
            .display()
            .to_string()
            .replace('\\', "/");
        zip.start_file(name, SimpleFileOptions::default())?;
        io::copy(&mut File::open(entry.path())?, &mut zip)?;
    }
    zip.finish()?;
    if serve {
        println!("Lakecursor field guide at http://127.0.0.1:8788/");
        docker(&[
            "run",
            "--rm",
            "-p",
            "127.0.0.1:8788:80",
            "-v",
            &format!("{}:/usr/share/nginx/html:ro", out.display()),
            "nginx:alpine",
        ])
        .run()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nested_guide_links() -> Result<()> {
        assert_eq!(
            link(
                "docs/testing.md",
                "../apache-flink/apache-iceberg/v2.0.x/README.md"
            )?,
            "@/docs/flink.md"
        );
        assert!(resolve(Path::new("docs"), "../../outside").is_err());
        Ok(())
    }
    #[test]
    fn validate_prefix_and_fragment() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        fs::create_dir(root.join("docs"))?;
        fs::write(root.join("index.html"), "<p id='guide'>")?;
        let page = root.join("docs/index.html");
        fs::write(&page, format!("<a href='{BASE}#guide'>"))?;
        check(root)?;
        assert!(fs::read_to_string(&page)?.contains("../#guide"));
        fs::write(page, "<a href='../#missing'>")?;
        assert!(check(root).is_err());
        Ok(())
    }
}
