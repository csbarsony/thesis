import os

import pytest

from spark_app.stream_processor import _validate_windows_hadoop


@pytest.mark.skipif(os.name != "nt", reason="Windows Hadoop setup only")
def test_windows_hadoop_requires_winutils(monkeypatch, tmp_path):
    monkeypatch.delenv("HADOOP_HOME", raising=False)
    with pytest.raises(RuntimeError, match="requires winutils.exe"):
        _validate_windows_hadoop()

    hadoop_home = tmp_path / "hadoop"
    bin_dir = hadoop_home / "bin"
    bin_dir.mkdir(parents=True)
    (bin_dir / "winutils.exe").touch()
    monkeypatch.setenv("HADOOP_HOME", str(hadoop_home))
    _validate_windows_hadoop()
