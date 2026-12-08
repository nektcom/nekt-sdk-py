"""The base install is the API client: it must import and work with no engine library present."""

import subprocess
import sys
import textwrap
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
# Every library an engine brings. None of them may be needed to call the API or upload a file.
ENGINE_LIBRARIES = ("pyspark", "delta", "pandas", "pyarrow", "deltalake", "pyiceberg", "google", "gcsfs", "s3fs", "sqlglot", "great_expectations", "backoff")


def run_without_engine_libraries(body: str) -> subprocess.CompletedProcess:
    """Run `body` in a new interpreter where importing any engine library fails."""
    script = textwrap.dedent(f"""
        import sys

        class Blocked:
            def find_spec(self, name, path=None, target=None):
                if name.split(".")[0] in {ENGINE_LIBRARIES!r}:
                    raise ImportError(f"{{name}} is not part of the base install")

        sys.meta_path.insert(0, Blocked())
    """) + textwrap.dedent(body)
    return subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, cwd=ROOT, timeout=120)


def test_the_base_install_requires_only_the_http_libraries():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    names = sorted(requirement.split(">")[0].split("=")[0].split("[")[0].strip() for requirement in project["dependencies"])
    assert names == ["requests", "tenacity"]
    extras = project["optional-dependencies"]
    assert {"python", "spark", "all"} <= set(extras)
    assert extras["all"] == ["nekt-sdk[python,spark]"]


def test_the_api_client_and_volume_upload_import_without_any_engine_library():
    done = run_without_engine_libraries("""
        import nekt
        from nekt import Environment
        from nekt.api import NektAPI
        from nekt.exceptions import ConfigurationLockedError, MissingDependencyError
        from nekt.services.volumes import VolumeService
        from nekt.types import TokenType
        print("ok", Environment.__name__, NektAPI.__name__, VolumeService.__name__)
    """)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "ok Environment NektAPI VolumeService"


@pytest.mark.parametrize(("engine", "library"), [("spark", "pyspark"), ("python", "pyarrow")])
def test_selecting_an_engine_without_its_extra_names_the_extra(engine, library):
    done = run_without_engine_libraries(f"""
        import importlib.util
        import nekt
        from nekt.exceptions import MissingDependencyError

        real = importlib.util.find_spec
        importlib.util.find_spec = lambda name, *a, **k: None if name == {library!r} else real(name, *a, **k)
        try:
            nekt.engine = {engine!r}
        except MissingDependencyError as error:
            print(error)
    """)
    assert done.returncode == 0, done.stderr
    assert f"pip install nekt-sdk[{engine}]" in done.stdout
