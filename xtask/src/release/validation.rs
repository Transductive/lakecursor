//! Reuse only the workflow runs produced by pushing this exact commit to main.
use crate::Run;
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{env, fs::OpenOptions, io::Write, process::Command, thread, time::Duration};

const REPO: &str = "Transductive/lakecursor";
const SERVER: &str = ".github/workflows/server.yml";
const DOCS: &str = ".github/workflows/docs.yml";

#[derive(Debug, PartialEq)]
enum Check {
    Missing,
    Pending,
    Recheck,
    Passed(u64),
}

fn check(runs: &[Value], path: &str, sha: &str) -> Check {
    let latest = runs
        .iter()
        .filter(|run| {
            run["path"] == path
                && run["event"] == "push"
                && run["head_branch"] == "main"
                && run["head_sha"] == sha
                && run["repository"]["full_name"] == REPO
                && run["head_repository"]["full_name"] == REPO
        })
        .max_by_key(|run| run["id"].as_u64());
    let Some(run) = latest else {
        return Check::Missing;
    };
    match (
        run["status"].as_str(),
        run["conclusion"].as_str(),
        run["id"].as_u64(),
    ) {
        (Some("completed"), Some("success"), Some(id)) if id > 0 => Check::Passed(id),
        (Some("queued" | "in_progress" | "waiting" | "pending" | "requested"), _, _) => {
            Check::Pending
        }
        _ => Check::Recheck,
    }
}

// A green server workflow may have intentionally skipped either streaming test.
fn has_streaming_checks(jobs: &Value, id: u64, sha: &str) -> bool {
    jobs["jobs"].as_array().is_some_and(|items| {
        items.iter().any(|job| {
            job["name"] == "kafka"
                && job["run_id"] == id
                && job["head_sha"] == sha
                && job["conclusion"] == "success"
                && job["steps"].as_array().is_some_and(|steps| {
                    ["Kafka consumer groups", "AutoMQ table topics"]
                        .iter()
                        .all(|&name| {
                            steps
                                .iter()
                                .any(|step| step["name"] == name && step["conclusion"] == "success")
                        })
                })
        })
    })
}

fn has_sdk(artifacts: &Value, id: u64, sha: &str) -> bool {
    artifacts["artifacts"].as_array().is_some_and(|items| {
        items.iter().any(|item| {
            item["name"] == "sdk-and-field-guide"
                && item["expired"] == false
                && item["workflow_run"]["id"] == id
                && item["workflow_run"]["head_sha"] == sha
                && item["workflow_run"]["head_branch"] == "main"
        })
    })
}

fn api(path: &str) -> Result<Value> {
    let response = Command::new("gh")
        .args(["api", &format!("repos/{REPO}/actions/{path}")])
        .read()?;
    Ok(serde_json::from_str(&response)?)
}

pub(crate) fn select() -> Result<()> {
    ensure!(env::var("GITHUB_REF_TYPE")? == "tag" && env::var("GITHUB_REPOSITORY")? == REPO);
    super::version()?;
    let sha = Command::new("git").args(["rev-parse", "HEAD"]).read()?;
    let tagged = Command::new("git")
        .args([
            "rev-parse",
            &format!("{}^{{commit}}", env::var("GITHUB_SHA")?),
        ])
        .read()?;
    ensure!(sha == tagged, "Unexpected checkout");
    let mut output = OpenOptions::new()
        .append(true)
        .open(env::var("GITHUB_OUTPUT")?)?;
    let query = format!("runs?branch=main&event=push&head_sha={sha}&per_page=100");
    // Tags often follow a merge within seconds. Allow one minute for runs to
    // appear and up to 15 minutes for queued work. Missing outputs run CI here.
    for poll in 0..=30 {
        let response = match api(&query) {
            Ok(response) => response,
            Err(error) => {
                eprintln!("Cannot read main runs ({error}), running both suites on the tag");
                return Ok(());
            }
        };
        let runs = response["workflow_runs"]
            .as_array()
            .context("Invalid Actions response")?;
        let server = check(runs, SERVER, &sha);
        let docs = check(runs, DOCS, &sha);
        println!("Main {sha}: server {server:?}, SDK {docs:?}");
        let waiting = |status: &Check| {
            (*status == Check::Missing && poll < 2) || (*status == Check::Pending && poll < 30)
        };
        if waiting(&server) || waiting(&docs) {
            thread::sleep(Duration::from_secs(30));
            continue;
        }
        if let Check::Passed(id) = server {
            let jobs = api(&format!("runs/{id}/jobs?filter=latest&per_page=100"));
            if jobs.is_ok_and(|items| has_streaming_checks(&items, id, &sha)) {
                writeln!(output, "server={id}")?;
            } else {
                println!("Cannot confirm both streaming checks, running server tests on the tag");
            }
        }
        if let Check::Passed(id) = docs {
            let artifacts = api(&format!("runs/{id}/artifacts"));
            if artifacts.is_ok_and(|items| has_sdk(&items, id, &sha)) {
                writeln!(output, "docs={id}")?;
            } else {
                println!("No matching SDK artifact available, rebuilding on the tag");
            }
        }
        break;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run() -> Value {
        json!({
            "id": 15, "path": SERVER, "event": "push", "head_branch": "main",
            "head_sha": "abc", "repository": {"full_name": REPO},
            "head_repository": {"full_name": REPO}, "status": "completed", "conclusion": "success"
        })
    }

    #[test]
    fn requires_exact_workflow_main_push_and_commit() {
        assert_eq!(check(&[run()], SERVER, "abc"), Check::Passed(15));
        assert_eq!(check(&[run()], DOCS, "abc"), Check::Missing);
        assert_eq!(check(&[run()], SERVER, "def"), Check::Missing);
        for (field, value) in [
            ("event", json!("pull_request")),
            ("event", json!("workflow_dispatch")),
            ("head_branch", json!("feature")),
            ("repository", json!({"full_name": "fork/lakecursor"})),
            ("head_repository", json!({"full_name": "fork/lakecursor"})),
        ] {
            let mut other = run();
            other[field] = value;
            assert_eq!(check(&[other], SERVER, "abc"), Check::Missing);
        }
    }

    #[test]
    fn newer_pending_or_unsuccessful_runs_prevent_reuse() {
        let mut latest = run();
        latest["id"] = json!(16);
        latest["status"] = json!("in_progress");
        assert_eq!(
            check(&[latest.clone(), run()], SERVER, "abc"),
            Check::Pending
        );
        latest["status"] = json!("completed");
        for conclusion in ["cancelled", "failure", "skipped", "timed_out", "neutral"] {
            latest["conclusion"] = json!(conclusion);
            assert_eq!(
                check(&[run(), latest.clone()], SERVER, "abc"),
                Check::Recheck
            );
        }
    }

    #[test]
    fn server_reuse_requires_both_streaming_steps_on_the_same_commit() {
        let mut response = json!({"jobs": [{
            "name": "kafka", "run_id": 42, "head_sha": "abc", "conclusion": "success",
            "steps": [
                {"name": "Kafka consumer groups", "conclusion": "success"},
                {"name": "AutoMQ table topics", "conclusion": "success"}
            ]
        }]});
        assert!(has_streaming_checks(&response, 42, "abc"));
        assert!(!has_streaming_checks(&response, 41, "abc"));
        assert!(!has_streaming_checks(&response, 42, "def"));
        assert!(!has_streaming_checks(&json!({"jobs": []}), 42, "abc"));
        for index in 0..2 {
            let mut partial = response.clone();
            partial["jobs"][0]["steps"][index]["conclusion"] = json!("skipped");
            assert!(!has_streaming_checks(&partial, 42, "abc"));
        }
        response["jobs"][0]["conclusion"] = json!("failure");
        assert!(!has_streaming_checks(&response, 42, "abc"));
    }

    #[test]
    fn sdk_must_belong_to_successful_docs_run_and_be_available() {
        let mut response = json!({"artifacts": [{
            "name": "sdk-and-field-guide", "expired": false,
            "workflow_run": {"id": 42, "head_sha": "abc", "head_branch": "main"}
        }]});
        assert!(has_sdk(&response, 42, "abc"));
        assert!(!has_sdk(&response, 41, "abc"));
        assert!(!has_sdk(&response, 42, "def"));
        assert!(!has_sdk(&json!({"artifacts": []}), 42, "abc"));
        response["artifacts"][0]["expired"] = json!(true);
        assert!(!has_sdk(&response, 42, "abc"));
    }
}
