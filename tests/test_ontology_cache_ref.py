# Tests for #371: non-release builds fetch the ontology cache of their own commit, and a source
# checkout uses its own data/ontologies files when they are the registered versions.

import hashlib
from pathlib import Path
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.ontology

ols = pytest.importorskip("sdrf_pipelines.ols.ols")
if not ols.OLS_AVAILABLE:
    pytest.skip("ontology dependencies not installed", allow_module_level=True)

COMMIT = "395a393f24c98f2405aa9d5394b64072a162580b"


@pytest.mark.parametrize(
    "version, commit, ref",
    [
        ("2.0.0", COMMIT, "v2.0.0"),
        ("v2.0.0", "", "v2.0.0"),
        ("2.0.1.dev3", COMMIT, COMMIT),
        ("0.0.0+release_2.0.0-version.864135a", COMMIT, COMMIT),
        ("2.0.1.dev3", "", "main"),
        ("dev", "not-a-commit", "main"),
    ],
)
def test_ref_for_version(version: str, commit: str, ref: str) -> None:
    assert ols._parse_version_to_branch(version, commit) == ref


def test_local_file_with_registered_hash_is_copied(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source, cache = tmp_path / "data", tmp_path / "cache"
    source.mkdir()
    (source / "efo.parquet").write_bytes(b"efo terms")
    (source / "cl.parquet").write_bytes(b"version git-lfs pointer")
    digest = hashlib.sha256(b"efo terms").hexdigest()
    monkeypatch.setattr(ols, "_local_ontology_dir", lambda: source)
    monkeypatch.setitem(ols.ONTOLOGY_REGISTRY, "efo.parquet", f"sha256:{digest}")
    downloader = SimpleNamespace(path=cache)

    ols._copy_local_ontology_file(downloader, "efo.parquet")
    ols._copy_local_ontology_file(downloader, "cl.parquet")  # hash differs: left to the download

    assert (cache / "efo.parquet").read_bytes() == b"efo terms"
    assert not (cache / "cl.parquet").exists()
