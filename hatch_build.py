"""Hatch build hook: record the git commit a build is made from."""
# The ontology cache is downloaded from GitHub at a git ref (see ``sdrf_pipelines.ols.ols``). A release uses its
# tag; any other build uses the commit written here, so it fetches the files of its own source tree instead of
# whatever ``main`` holds later (#371).

import os
import subprocess  # nosec B404 - runs git with fixed arguments
from typing import Any

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

BUILD_INFO = os.path.join("src", "sdrf_pipelines", "_build_info.py")


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        path = os.path.join(self.root, BUILD_INFO)
        try:
            commit = subprocess.check_output(  # nosec B603 B607
                ["git", "rev-parse", "HEAD"], cwd=self.root, stderr=subprocess.DEVNULL, text=True
            ).strip()
        except (OSError, subprocess.CalledProcessError):
            commit = ""
        # Without git (e.g. a wheel built from an sdist) keep the file the sdist was built with
        if commit or not os.path.exists(path):
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(
                    f'"""Written at build time by hatch_build.py; not tracked in git."""\n\nCOMMIT_ID = {commit!r}\n'
                )
        build_data["artifacts"].append(BUILD_INFO.replace(os.sep, "/"))
