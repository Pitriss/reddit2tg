#!/usr/bin/env python3
"""Build standalone browser-extension ZIPs without third-party dependencies."""

import json
import re
from pathlib import Path
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "browser-extension"
DIST = ROOT / "dist"
FILES = ("popup.html", "popup.css", "popup.mjs", "session.mjs")


def add(archive, name, data):
    info = ZipInfo(name, (1980, 1, 1, 0, 0, 0))
    info.compress_type = ZIP_DEFLATED
    info.external_attr = 0o644 << 16
    archive.writestr(info, data)


def main():
    version = re.search(r'^version = "([^"]+)"', (ROOT / "Cargo.toml").read_text(), re.M).group(1)
    DIST.mkdir(exist_ok=True)
    # Browser manifest versions are numeric. Keep prerelease CI packages on the
    # development manifest version; stable releases track the application version.
    browser_version = version if re.fullmatch(r"[0-9]+(?:\.[0-9]+){1,3}", version) else None

    for browser in ("firefox", "chromium"):
        manifest = json.loads((SRC / "manifest.json").read_text())
        if browser_version:
            manifest["version"] = browser_version
        if browser == "firefox":
            manifest["browser_specific_settings"] = {
                "gecko": {
                    "id": "session-export@reddit2tg.pitriss",
                    "strict_min_version": "128.0",
                    "data_collection_permissions": {"required": ["none"]},
                }
            }
        output = DIST / f"reddit2tg-nonha-browser-{browser}-{version}.zip"
        with ZipFile(output, "w") as archive:
            add(archive, "manifest.json", (json.dumps(manifest, indent=2) + "\n").encode())
            for name in FILES:
                add(archive, name, (SRC / name).read_bytes())
        with ZipFile(output) as archive:
            assert archive.testzip() is None
            assert set(archive.namelist()) == {"manifest.json", *FILES}
            packaged_manifest = json.loads(archive.read("manifest.json"))
            if browser_version:
                assert packaged_manifest["version"] == browser_version
        print(output)


if __name__ == "__main__":
    main()
