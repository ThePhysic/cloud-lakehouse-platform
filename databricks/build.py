"""Build a deployable wheel from the same modules as the local Spark application."""

import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent


def main():
    with TemporaryDirectory() as tmp:
        pkg = Path(tmp)
        for name in ("lakehouse", "contracts"):
            shutil.copytree(
                HERE.parent / name, pkg / name, ignore=shutil.ignore_patterns("__pycache__")
            )
        (pkg / "pyproject.toml").write_text(
            """
[build-system]
requires = ["setuptools>=68", "wheel"]
build-backend = "setuptools.build_meta"

[project]
name = "p7_logistics"
version = "0.1.0"
requires-python = ">=3.12"

[project.scripts]
catchup = "lakehouse.job:main"

[tool.setuptools]
packages = ["lakehouse", "contracts"]
""".strip()
        )
        subprocess.run(
            [
                sys.executable,
                "-m",
                "pip",
                "wheel",
                "--no-deps",
                "--wheel-dir",
                str(HERE / "dist"),
                str(pkg),
            ],
            check=True,
        )


if __name__ == "__main__":
    main()
