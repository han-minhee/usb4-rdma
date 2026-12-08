#!/usr/bin/env sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

if [ "$(uname -s)" != Linux ] || [ -n "$(git status --porcelain)" ]; then
    echo 'Run the release preflight from a clean Linux checkout.' >&2
    exit 1
fi

RUSTDOCFLAGS="${RUSTDOCFLAGS:+$RUSTDOCFLAGS }-D warnings" \
    cargo doc --locked --no-deps -p usb4-rdma
cargo publish --dry-run --workspace --locked --all-features --registry crates-io
cargo package --workspace --locked --all-features --registry crates-io --no-verify

python3 - <<'PY'
import json
from pathlib import Path
import subprocess
import tarfile

metadata = json.loads(subprocess.check_output([
    "cargo", "metadata", "--locked", "--no-deps", "--format-version", "1",
]))
revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
package_dir = Path(metadata["target_directory"]) / "package"
workspace = set(metadata["workspace_members"])
readme = Path("crates/README.md").read_bytes()
license_text = Path("LICENSE").read_bytes()

for package in metadata["packages"]:
    if package["id"] not in workspace or package["publish"] == []:
        continue
    name = package["name"]
    release = f"{name}-{package['version']}"
    archive_path = package_dir / f"{release}.crate"
    with tarfile.open(archive_path) as archive:
        def read_file(path):
            member = archive.getmember(f"{release}/{path}")
            if not member.isfile():
                raise SystemExit(f"{archive_path}: {path} is not a regular file")
            return archive.extractfile(member).read()

        expected = {"README.md": readme, "LICENSE": license_text}
        if name == "usb4-rdma":
            example = "examples/round_trip.rs"
            expected[example] = Path(package["manifest_path"]).parent.joinpath(example).read_bytes()
        if name == "usb4-llama-rpc":
            header = "include/usb4_rpc.h"
            expected[header] = Path(header).read_bytes()
        for path, contents in expected.items():
            if read_file(path) != contents:
                raise SystemExit(f"{archive_path}: {path} differs from the checkout")
        if name == "usb4-rdma-ctl" and not read_file("Cargo.lock"):
            raise SystemExit(f"{archive_path}: Cargo.lock is empty")
        vcs = json.loads(read_file(".cargo_vcs_info.json"))["git"]
        if vcs["sha1"] != revision or vcs.get("dirty"):
            raise SystemExit(f"{archive_path}: source revision differs from clean HEAD")
    print(f"Verified {archive_path.name}")
PY
