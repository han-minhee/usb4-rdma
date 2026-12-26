"""Build the public guide from the repository's Markdown and measured results."""
from pathlib import Path
import posixpath
import re
import shutil
import subprocess
import tempfile
from urllib.parse import urlsplit

from mkdocs.commands.build import build
from mkdocs.config import load_config

SITE = Path(__file__).resolve().parent
ROOT = SITE.parent
REPO = "https://github.com/han-minhee/usb4-rdma"
EXAMPLE = "crates/usb4-rdma/examples/round_trip.rs"


def extract_performance(readme: str) -> str:
    section = readme.split("## Performance\n", 1)[1]
    for marker in ("<!-- /performance -->", "\n## ", "\n[Architecture]"):
        if marker in section:
            section = section.split(marker, 1)[0]
            break
    return section.strip()


def main():
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    files = [*ROOT.glob("docs/*.md"), *ROOT.glob("adapters/*/README.md"),
             ROOT / "crates/README.md", ROOT / "benchmarks/README.md",
             ROOT / "CHANGELOG.md", ROOT / "SECURITY.md"]
    pages = {p.relative_to(ROOT).as_posix(): p.read_text(encoding="utf-8") for p in files}
    home = (SITE / "index.md").read_text(encoding="utf-8")
    if "<!-- measured performance -->" in home:
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        home = home.replace("<!-- measured performance -->", extract_performance(readme))
    pages["index.md"] = home
    pages["sdk/round-trip.md"] = (
        "# One-sided write and read-back\n\n"
        "Start both [emulated daemons](../docs/QUICKSTART.md#local-emulation) and run "
        "this example against their sockets. It clears the local buffer between the write "
        "and read, then checks the returned bytes. "
        f"[View round_trip.rs on GitHub]({REPO}/blob/{revision}/{EXAMPLE})\n\n"
        f"```rust\n{(ROOT / EXAMPLE).read_text(encoding='utf-8')}```\n")
    assets = {
        "docs/usb4-rdma-topology.svg": ROOT / "docs/usb4-rdma-topology.svg",
        "docs/usb4-rdma-icon.svg": ROOT / "docs/usb4-rdma-icon.svg",
        "assets/usb4-rdma-icon.svg": ROOT / "docs/usb4-rdma-icon.svg",
        "assets/project.css": SITE / "project.css",
        "assets/project.js": SITE / "project.js",
    }
    for p in ROOT.glob("benchmarks/results/*.png"):
        assets[p.relative_to(ROOT).as_posix()] = p

    def link(match, page):
        url = match[1]
        path, _, fragment = url.partition("#")
        suffix = "#" + fragment if fragment else ""
        if not path:
            return match[0]
        remote = re.match(re.escape(REPO) + r"/(?:blob|tree)/main/(.+)$", path)
        if remote:
            target = remote[1]
        elif urlsplit(path).scheme:
            return match[0]
        else:
            target = posixpath.normpath(posixpath.join(posixpath.dirname(page), path))
        if target in pages or target in assets:
            dest = posixpath.relpath(target, posixpath.dirname(page) or ".")
        else:
            source = ROOT / target
            if not source.exists():
                raise ValueError(f"{page}: missing link target {target}")
            kind = "tree" if source.is_dir() else "blob"
            dest = f"{REPO}/{kind}/{revision}/{target}"
        return f"]({dest}{suffix})"

    with tempfile.TemporaryDirectory() as tmp:
        docs = Path(tmp)
        for name, content in pages.items():
            path = docs / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(re.sub(r"\]\(([^()\s]+)\)", lambda m: link(m, name), content),
                            encoding="utf-8")
        for name, source in assets.items():
            dest = docs / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, dest)
        config = load_config(config_file=str(SITE / "mkdocs.yml"), docs_dir=str(docs),
                             site_dir=str(ROOT / "target/pages"), strict=True)
        build(config)


if __name__ == "__main__":
    main()
