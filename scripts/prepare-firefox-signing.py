#!/usr/bin/env python3
"""Prepare a stable Firefox extension source tree for Mozilla unlisted signing."""

import json
import re
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "browser-extension"
DESTINATION = ROOT / "dist" / "firefox-sign-source"
FILES = ("popup.html", "popup.css", "popup.mjs", "session.mjs")
ADDON_ID = "session-export@reddit2tg.pitriss"


def main():
    cargo = (ROOT / "Cargo.toml").read_text()
    match = re.search(r'^version = "([^"]+)"', cargo, re.M)
    if not match:
        raise SystemExit("Cannot read application version from Cargo.toml")
    version = match.group(1)
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+){1,3}", version):
        print("Skipping Firefox signing source for prerelease application version")
        return

    manifest = json.loads((SOURCE / "manifest.json").read_text())
    manifest["version"] = version
    manifest["browser_specific_settings"] = {
        "gecko": {
            "id": ADDON_ID,
            "strict_min_version": "128.0",
            "data_collection_permissions": {"required": ["none"]},
        }
    }

    if DESTINATION.exists():
        shutil.rmtree(DESTINATION)
    DESTINATION.mkdir(parents=True)
    (DESTINATION / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    for name in FILES:
        shutil.copy2(SOURCE / name, DESTINATION / name)
    print(f"Prepared Firefox extension {ADDON_ID} version {version}")


if __name__ == "__main__":
    main()
