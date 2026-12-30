"""Out-of-tree test harness.

The plugin lives outside the Hermes checkout, so the tests cannot import it as
``plugins.platforms.valse`` (and the real loader uses a hash-derived synthetic
namespace anyway). They also need the Hermes repo importable, and must never
touch a real ``~/.hermes``. This conftest provides all three:

* ``HERMES_REPO`` (default: the sibling ``hermes-agent``) goes on ``sys.path``.
* ``HERMES_HOME`` is pinned to a scratch dir before any Hermes import happens.
* The plugin package is loaded from THIS repo as ``valse_platform``.
"""
import importlib.util
import os
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]

_hermes = os.environ.get("HERMES_REPO") or str(REPO.parent / "hermes-agent")
if not (Path(_hermes) / "gateway").is_dir():
    raise RuntimeError(f"HERMES_REPO={_hermes!r} has no gateway/ — set it to a Hermes checkout")
if _hermes not in sys.path:
    sys.path.insert(0, _hermes)

os.environ.setdefault("HERMES_HOME", tempfile.mkdtemp(prefix="valse-test-home-"))

if "valse_platform" not in sys.modules:
    _spec = importlib.util.spec_from_file_location(
        "valse_platform", REPO / "__init__.py", submodule_search_locations=[str(REPO)])
    _module = importlib.util.module_from_spec(_spec)
    sys.modules["valse_platform"] = _module
    _spec.loader.exec_module(_module)
