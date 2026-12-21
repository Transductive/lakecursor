use crate::Run;
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    process::Command,
};
use walkdir::WalkDir;

// Capture licenses for the actual Linux dependency graph, excluding dev and build edges.
// This runs in the builder, where Cargo has already verified the locked source archives.
pub fn server() -> Result<()> {
    let rustc = Command::new("rustc").arg("-vV").read()?;
    let host = rustc
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .context("Missing host")?;
    let target = std::env::var("CARGO_BUILD_TARGET").unwrap_or_else(|_| host.to_owned());
    let metadata: Value = serde_json::from_str(
        &Command::new("cargo")
            .args([
                "metadata",
                "--locked",
                "--format-version=1",
                "--filter-platform",
                &target,
            ])
            .read()?,
    )?;
    let graph = &metadata["resolve"];
    let nodes: BTreeMap<_, _> = graph["nodes"]
        .as_array()
        .context("Missing nodes")?
        .iter()
        .map(|node| (node["id"].as_str().unwrap(), node))
        .collect();
    let mut queue = vec![graph["root"].as_str().context("Missing root package")?];
    let mut used = BTreeSet::new();
    while let Some(id) = queue.pop() {
        if !used.insert(id) {
            continue;
        }
        for dep in nodes[id]["deps"].as_array().unwrap() {
            if dep["dep_kinds"]
                .as_array()
                .unwrap()
                .iter()
                .any(|kind| kind["kind"].is_null())
            {
                queue.push(dep["pkg"].as_str().unwrap());
            }
        }
    }
    ensure!(used.len() > 1, "Missing runtime dependencies");
    let out = Path::new("/notices");
    fs::create_dir_all(out)?;
    let mut index = String::new();
    for pkg in metadata["packages"].as_array().unwrap() {
        if pkg["source"].is_null() || !used.contains(pkg["id"].as_str().unwrap()) {
            continue;
        }
        let name = format!(
            "{}-{}",
            pkg["name"].as_str().unwrap(),
            pkg["version"].as_str().unwrap()
        );
        let license = pkg["license"].as_str().unwrap_or("see license file");
        index.push_str(&format!("{name}  {license}\n"));
        let root = Path::new(pkg["manifest_path"].as_str().unwrap())
            .parent()
            .unwrap();
        for entry in WalkDir::new(root) {
            let entry = entry?;
            if !entry.file_type().is_file() {
                continue;
            }
            let file = entry.file_name().to_string_lossy().to_ascii_uppercase();
            if [
                "LICENSE",
                "LICENCE",
                "COPYING",
                "COPYRIGHT",
                "NOTICE",
                "UNLICENSE",
                "THIRD-PARTY",
            ]
            .iter()
            .any(|prefix| file.starts_with(prefix))
                || pkg["license_file"]
                    .as_str()
                    .is_some_and(|f| root.join(f) == entry.path())
            {
                let dest = out.join(&name).join(entry.path().strip_prefix(root)?);
                fs::create_dir_all(dest.parent().unwrap())?;
                fs::copy(entry.path(), dest)?;
            }
        }
        if !out.join(&name).is_dir() {
            eprintln!("No bundled notice file for {name} ({license})");
        }
    }
    // tonic-prost ships without a license file and shares tonic's repository license.
    for pkg in metadata["packages"].as_array().unwrap() {
        if pkg["name"] == "tonic-prost" && used.contains(pkg["id"].as_str().unwrap()) {
            let v = pkg["version"].as_str().unwrap();
            let path = out.join(format!("tonic-prost-{v}"));
            if !path.exists() {
                fs::create_dir_all(&path)?;
                fs::copy(out.join(format!("tonic-{v}/LICENSE")), path.join("LICENSE"))?;
            }
        }
    }
    fs::write(out.join("DEPENDENCIES.txt"), index)?;
    Ok(())
}
