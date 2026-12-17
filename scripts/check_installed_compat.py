# Copyright (c) 2026 Workflow Controller Contributors
#
# Licensed under the MIT License (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://opensource.org/licenses/MIT
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Exercise the installed wheels with frozen callers and no checkout on sys.path."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import runpy
import sys
from contextlib import chdir
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch


def main() -> None:
    """Run with the clean kernel-only interpreter and Python's -I flag."""
    if not sys.flags.isolated or not __debug__:
        raise RuntimeError("Use python -I without optimization")
    root = Path(__file__).resolve().parents[1]
    if importlib.util.find_spec("workflow_controller.plugins.graph") is not None:
        raise RuntimeError("This check expects an installation without Graph")
    checks = runpy.run_path(str(root / "tests/compat/axcor/verify_axcor_behavior.py"))
    with TemporaryDirectory() as tmp, chdir(tmp), patch.dict(os.environ, HOME=tmp):
        asyncio.run(checks["check"]())
        for name, module in sys.modules.copy().items():
            source = getattr(module, "__file__", None)
            if source and name.startswith("workflow_controller."):
                assert Path(source).resolve().is_relative_to(Path(sys.prefix).resolve()), source
    print("PASS installed kernel without Graph")


if __name__ == "__main__":
    main()
