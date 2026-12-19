"""Build the private field guide from checked-in Markdown and the matching SDK."""
import argparse
import functools
import http.server
import io
import os
from pathlib import Path
import posixpath
import re
import shutil
import subprocess
import tarfile
import tempfile
from html.parser import HTMLParser
from urllib.parse import unquote, urlsplit
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "dist/site"
SDK = ROOT / "dist/lakewatch-sdk-v1.tar.gz"
BASE = "https://transductive.github.io/lakewatch/"
REPO = "https://github.com/Transductive/lakewatch/blob/main/"

# Reuse the repository's guides. Only navigation and summaries live here.
GUIDES = [
    ("Start here", "getting-started", "Your first reader", "Run the simulator, then connect streaming jobs on Iceberg or Hudi.", "docs/getting-started.md"),
    ("Start here", "readers", "Reading the graph", "Trace a branch, cross a compaction and compare both lag measurements.", "docs/readers.md"),
    ("Iceberg", "flink", "Iceberg on Flink", "Follow split assignments and completed plans across parallel workers.", "flink/README.md"),
    ("Iceberg", "spark", "Iceberg on Spark", "Read micro-batch offsets and attach a listener to an existing query.", "spark/README.md"),
    ("Hudi", "hudi-spark", "Hudi on Spark", "Track a named streaming query through completed writes on a Hudi table.", "hudi-spark/README.md"),
    ("Hudi", "hudi-flink", "Hudi on Flink", "Wrap a Hudi Source V2 and follow split acknowledgements across workers.", "hudi-flink/README.md"),
    ("Integrations", "protocol", "Custom readers", "Report discoveries and progress from another engine.", "docs/protocol.md"),
    ("Operations", "deployment", "Deployment", "Configure Basic Auth, gateway paths and HTTP forward proxies.", "deploy/README.md"),
    ("Operations", "storage", "Storage and eviction", "Set a retention budget and find out how much history remains.", "docs/storage.md"),
    ("Operations", "observability", "OpenTelemetry", "Export reader metrics and understand gaps in a time series.", "docs/observability.md"),
    ("Operations", "testing", "Tests and benchmarks", "Reproduce the five-reader run and the 10,000-reader memory benchmark.", "docs/testing.md"),
    ("Reference", "api", "API reference", "Browse the generated Java APIs and the reporting protocol.", "site/content/docs/api.md"),
    ("Reference", "sdk", "Reader SDK v1", "Check event types, required fields and retry behavior.", "proto/SDK-v1.md"),
    ("Reference", "development", "Development", "Build the components and verify changes locally.", "site/content/docs/development.md"),
]
FILES = ["proto/lakewatch.proto", "proto/reader-v1.jsonl", "deploy/lakewatch.conf"]


def guides(source):
    pages = {file: slug for _, slug, _, _, file in GUIDES}
    last = None
    for index, (category, slug, title, intro, file) in enumerate(GUIDES, 1):
        def link(match):
            url = match[1]
            if url.startswith(("https:", "http:", "@/", "#")):
                return match[0]
            if url.startswith(("api/", "files/")):
                return "](" + BASE + url + ")"
            path = posixpath.normpath(posixpath.join(posixpath.dirname(file), url))
            if path in pages:
                return f"](@/docs/{pages[path]}.md)"
            if path in FILES:
                return f"]({BASE}files/{Path(path).name})"
            if not (ROOT / path).is_file():
                raise ValueError(f"Missing link from {file} to {path}")
            return f"]({REPO}{path})"

        body = (ROOT / file).read_text(encoding="utf-8").split("\n", 1)[1]
        body = re.sub(r"\]\(([^)]+)\)", link, body)
        front = f'''+++
title = "{title}"
description = "{intro}"
weight = {index}
[extra]
category = "{category}"
first = {str(category != last).lower()}
api = {str(slug in ("spark", "flink", "hudi-spark", "hudi-flink")).lower()}
+++
'''
        (source / f"content/docs/{slug}.md").write_text(front + body, encoding="utf-8")
        last = category


def api_docs():
    with tarfile.open(SDK, "r:gz") as archive:
        for engine in ("flink", "spark", "hudi-spark", "hudi-flink"):
            jar, = [path for path in archive.getnames()
                    if path.startswith(f"lakewatch-{engine}-") and path.endswith("-javadoc.jar")]
            with ZipFile(io.BytesIO(archive.extractfile(jar).read())) as docs:
                for entry in docs.namelist():
                    if not entry.startswith("META-INF/"):
                        docs.extract(entry, OUT / "api" / engine)
            # Keep the JDK's own layout, search and navigation.
            css = OUT / "api" / engine / "stylesheet.css"
            with css.open("a", encoding="utf-8") as style:
                style.write("\n.top-nav{background:#214da9} .nav-bar-cell1-rev{background:#dceaff} "
                            "body{font-family:system-ui,sans-serif;color:#152038} a:link{color:#2459cc}\n")


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids = set()
        self.urls = []

    def handle_starttag(self, tag, attrs):
        for key, value in attrs:
            if key == "id":
                self.ids.add(value)
            elif key in ("href", "src") and value:
                self.urls.append(value)


def check():
    pages = {}
    for page in OUT.rglob("*.html"):
        html = page.read_text(encoding="utf-8")
        if "api" != page.relative_to(OUT).parts[0]:
            # All assets and pages must work at an arbitrary proxy prefix.
            prefix = os.path.relpath(OUT, page.parent).replace("\\", "/") + "/"
            html = html.replace(BASE, prefix)
            page.write_text(html, encoding="utf-8")
        pages[page.resolve()] = parser = Links()
        parser.feed(html)
    for page, parser in pages.items():
        for url in parser.urls:
            ref = urlsplit(url)
            if ref.scheme:
                continue
            target = (page.parent / unquote(ref.path)).resolve() if ref.path else page
            if target.is_dir():
                target /= "index.html"
            if not target.is_relative_to(OUT.resolve()) or not target.is_file():
                raise ValueError(f"Missing local asset on {page}: {url}")
            if ref.fragment and target in pages and unquote(ref.fragment) not in pages[target].ids:
                raise ValueError(f"Missing fragment on {page}: {url}")
    print(f"Verified {len(pages)} HTML pages including all four Java APIs", flush=True)


def build(reuse):
    # Create the bind mount as the caller so Zola can write beside the SDK on Linux.
    OUT.parent.mkdir(exist_ok=True)
    if not reuse:
        subprocess.run(["docker", "compose", "run", "--rm", "sdk"], cwd=ROOT, check=True)
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp) / "site"
        shutil.copytree(ROOT / "site", source, ignore=shutil.ignore_patterns("public"))
        guides(source)
        subprocess.run(["zola", "build", "--output-dir", str(OUT), "--force"], cwd=source, check=True)
    (OUT / "files").mkdir(exist_ok=True)
    for file in FILES:
        shutil.copy(ROOT / file, OUT / "files")
    (OUT / ".nojekyll").touch()
    api_docs()
    check()
    shutil.make_archive(str(ROOT / "dist/lakewatch-site"), "zip", OUT)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--reuse-sdk", action="store_true")
    parser.add_argument("--serve", action="store_true")
    args = parser.parse_args()
    build(args.reuse_sdk)
    if args.serve:
        handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=OUT)
        with http.server.ThreadingHTTPServer(("127.0.0.1", 8788), handler) as server:
            print("Lakewatch field guide at http://127.0.0.1:8788/", flush=True)
            server.serve_forever()
