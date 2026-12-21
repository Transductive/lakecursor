"""Version gate and local release packaging shared by mise and Actions."""
import gzip
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import time
import tomllib
from urllib.request import urlopen
from xml.etree import ElementTree
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
DIST = ROOT / "dist"
SDK = DIST / "lakewatch-sdk-v1.tar.gz"
SITE = DIST / "lakewatch-site.zip"
IMAGE = DIST / "lakewatch-linux-amd64.tar.gz"
ENGINES = ("flink", "spark", "hudi-flink", "hudi-spark")


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def versions():
    version = tomllib.loads((ROOT / "Cargo.toml").read_text())["package"]["version"]
    require(re.fullmatch(r"\d+\.\d+\.\d+", version), "Expected a numeric release version")
    lock = tomllib.loads((ROOT / "Cargo.lock").read_text())["package"]
    require(any(p["name"] == "lakewatch" and p["version"] == version for p in lock), "Update Cargo.lock")
    for module in (*ENGINES, "java", "java-grpc"):
        pom = ElementTree.parse(ROOT / module / "pom.xml")
        for field in ["{*}version", "{*}parent/{*}version"] if module in ENGINES else ["{*}version"]:
            require(pom.findtext(field) == version, f"{module}/pom.xml must match {version}")
    if os.getenv("GITHUB_REF_TYPE") == "tag":
        require(os.getenv("GITHUB_REF_NAME") == "v" + version, f"Expected release tag v{version}")
    print(f"Verified Lakewatch {version} in Cargo, the lockfile and all Maven modules", flush=True)
    return version


def verify_sdk(version):
    names = {f"lakewatch-{engine}-{version}{suffix}.jar"
             for engine in ENGINES for suffix in ("", "-javadoc")}
    names.add(f"lakewatch-grpc-{version}.jar")
    with tarfile.open(SDK) as tar:
        actual = {m.name for m in tar if m.name.endswith(".jar") and m.size > 0}
        require(actual == names, f"Unexpected or missing SDK files: {actual ^ names}")
        checked = set()
        for line in tar.extractfile("SHA256SUMS").read().decode().splitlines():
            expected, name = line.split()
            require(hashlib.sha256(tar.extractfile(name).read()).hexdigest() == expected, f"Checksum failed for {name}")
            checked.add(name)
        require(names <= checked, "Incomplete SDK checksums")
    print("Verified the four reader JARs, Javadocs, optional gRPC JAR and SDK checksums")


def output(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def bundle(version):
    verify_sdk(version)
    with ZipFile(SITE) as site:
        require("index.html" in site.namelist() and site.testzip() is None, "Invalid site ZIP")
    image = "lakewatch:v" + version
    revision = output("git", "rev-parse", "HEAD")
    subprocess.run(["docker", "build", "--platform", "linux/amd64", "--label",
                    f"org.opencontainers.image.revision={revision}", "-t", image, "."], cwd=ROOT, check=True)
    require(output("docker", "run", "--rm", image, "--version") == "lakewatch " + version, "Wrong image version")
    server = output("docker", "run", "--rm", "-d", "-p", "127.0.0.1::7878", image)
    try:
        address = output("docker", "port", server, "7878/tcp")
        for _ in range(30):
            try:
                with urlopen(f"http://{address}/healthz", timeout=2) as health:
                    if health.status == 200:
                        break
            except OSError:
                time.sleep(0.5)
        else:
            raise SystemExit("Release image did not become healthy")
    finally:
        subprocess.run(["docker", "stop", server], check=True)
    tmp = IMAGE.with_suffix(".tmp")
    with subprocess.Popen(["docker", "save", image], stdout=subprocess.PIPE) as proc, gzip.open(tmp, "wb") as out:
        shutil.copyfileobj(proc.stdout, out)
        require(proc.wait() == 0, "Docker image export failed")
    tmp.replace(IMAGE)
    with (DIST / "SHA256SUMS").open("w", encoding="ascii", newline="\n") as checksums:
        for path in (IMAGE, SDK, SITE):
            with path.open("rb") as data:
                digest = hashlib.file_digest(data, "sha256").hexdigest()
            print(digest, " " + path.name, file=checksums)
    print(f"Lakewatch v{version} archives and SHA256SUMS ready in {DIST}")


if __name__ == "__main__":
    version = versions()
    if sys.argv[1] == "sdk":
        DIST.mkdir(exist_ok=True)
        subprocess.run(["docker", "compose", "run", "--rm", "sdk"], cwd=ROOT, check=True)
        verify_sdk(version)
    elif sys.argv[1] == "bundle":
        bundle(version)
    elif sys.argv[1] != "check":
        raise SystemExit("Expected check, sdk or bundle")
