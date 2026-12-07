# Copyright (c) 2026 Eric Grynspan. All rights reserved.
"""Fails the build if private notes or local machine paths land in a tracked file."""
from __future__ import annotations

import re
import subprocess

from src.config.settings import ROOT

# Assembled from parts so this file does not match itself.
BANNED = re.compile("|".join([
    "inter" + "view", "own this " + "cold", "ownership " + "gate", "synth" + "etic",
    r"C:[\\/]+" + "Users", "Drop" + "box",
]), re.IGNORECASE)
SKIP = {"LICENSE", "tests/test_public_text.py", ".gitignore"}


def test_tracked_files_carry_no_private_notes():
    names = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split("\n")
    found = []
    for name in filter(None, names):
        if name in SKIP or name.endswith((".png", ".jpg", ".pdf")):
            continue
        for number, line in enumerate((ROOT / name).read_text(encoding="utf-8", errors="ignore").splitlines(), 1):
            if BANNED.search(line):
                found.append(f"{name}:{number}: {line.strip()[:80]}")
    assert not found, "\n".join(found)
