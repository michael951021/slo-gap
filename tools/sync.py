#!/usr/bin/env python3
"""Copy the shared harness into every task (Harbor tasks must be self-contained).
Run after ANY edit under harness/. Never edit the copies inside tasks/."""
import pathlib, shutil
root = pathlib.Path(__file__).resolve().parent.parent
for task in sorted((root / "tasks").iterdir()):
    if not (task / "task.toml").exists():
        continue
    for dest in (task / "environment" / "harness", task / "tests" / "harness"):
        shutil.rmtree(dest, ignore_errors=True)
        dest.mkdir(parents=True)
        for f in (root / "harness").glob("*.py"):
            shutil.copy(f, dest / f.name)
    print("synced", task.name)
