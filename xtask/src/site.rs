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
const OUT: &str = "dist/site";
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
    // The same Zola build runs in documentation-only CI without the SDK.
    // Only packaging supplies the reader slugs for generated Javadoc links.
    Command::new("mise")
        .args(["-C", "site", "exec", "--", "node", "build.mjs", "--release"])
        .args(java::READERS.map(|reader| reader.slug))
        .run()?;
    let out = env::current_dir()?.join(OUT);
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
    fn rejects_escaping_asset_paths() {
        assert!(resolve(Path::new("docs"), "../../outside").is_err());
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
