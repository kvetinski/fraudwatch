import hashlib
from io import BytesIO

import pandas as pd
import pytest

from fraudwatch_ml import handbook


def test_pinned_input_checks_the_same_bytes_passed_to_pandas(tmp_path, monkeypatch):
    path = tmp_path / "2018-04-01.pkl"
    path.write_bytes(b"known")
    monkeypatch.setattr(handbook, "DEFAULT_DIR", tmp_path)
    monkeypatch.setitem(handbook.PIN["sha256"], path.name, hashlib.sha256(b"known").hexdigest())
    reads = []

    def read(data):
        assert isinstance(data, BytesIO)
        reads.append(data.getvalue())

    monkeypatch.setattr(pd, "read_pickle", read)
    handbook.read_day(path)
    path.write_bytes(b"different")
    with pytest.raises(ValueError, match="checksum mismatch"):
        handbook.read_day(path)
    assert reads == [b"known"]


def test_manifest_covers_all_expected_days():
    assert set(handbook.PIN["sha256"]) == {
        day.strftime("%Y-%m-%d.pkl") for day in pd.date_range("2018-04-01", "2018-09-30")
    }
