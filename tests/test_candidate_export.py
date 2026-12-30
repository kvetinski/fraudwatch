import json
import sys
from types import SimpleNamespace

import pytest

from fraudwatch_ml.model_integrity import sha256_tree
from scripts import export_candidate_model as export


@pytest.mark.parametrize("change", [None, "version", "registry", "bytes", "baseline", "manifest"])
def test_export_only_reuses_verified_candidate(tmp_path, monkeypatch, change):
    model = tmp_path / "model"
    model.mkdir()
    weights = model / "weights"
    weights.write_bytes(b"fixture")
    manifest = {
        "model_name": "fraudwatch-hgb",
        "model_version": "1",
        "model_reference": "models:/fraudwatch-hgb/1",
        "model_digest": f"sha256:{sha256_tree(model)}",
        "run_id": "original",
        "feature_names": list(export.FEATURE_NAMES),
        "feature_schema_version": export.FEATURE_SCHEMA_VERSION,
        "dataset_fingerprint": "test",
        "monitoring_baseline_available": True,
    }
    metadata = tmp_path / "manifest.json"
    metadata.write_text(json.dumps(manifest))
    (tmp_path / "monitoring-baseline.json").write_text(json.dumps({"identity": manifest}))
    version = SimpleNamespace(version="1", run_id="original")
    client = SimpleNamespace(get_model_version_by_alias=lambda *_: version)
    monkeypatch.setattr(export, "MlflowClient", lambda: client)
    monkeypatch.setattr(export.mlflow, "set_tracking_uri", lambda _: None)
    monkeypatch.setattr(export.mlflow, "set_registry_uri", lambda _: None)
    monkeypatch.setattr(sys, "argv", ["export", "--output", str(tmp_path)])
    if change == "version":
        version.version = "2"
    elif change == "registry":
        version.run_id = "different"
    elif change == "bytes":
        weights.write_bytes(b"damaged")
    elif change == "manifest":
        metadata.write_text("malformed")
    elif change == "baseline":
        (tmp_path / "monitoring-baseline.json").unlink()
    before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    if change:
        with pytest.raises(SystemExit, match="moving it aside"):
            export.main()
    else:
        export.main()
    assert before == {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
