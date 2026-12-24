from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from ingest.gdelt_csv import __main__ as mod2
from ingest.gdelt_manifest import __main__ as mod1


def test_manifest_main(monkeypatch, tmp_path):
    monkeypatch.setenv("RUN_ID", "test-run")
    monkeypatch.setenv("XCOM_OUT", str(tmp_path))

    with (
        patch.object(mod1, "get_conn"),
        patch.object(mod1, "create_table"),
        patch.object(mod1, "run_check_latest", return_value={}),
        patch.object(mod1, "insert_record"),
        patch.object(mod1, "pickle_and_dump") as dump,
        patch.object(mod1.os, "replace"),
    ):
        mod1.main()
        dump.assert_called_once()


def test_manifest_main_failure(monkeypatch, tmp_path):
    monkeypatch.setenv("RUN_ID", "test-run")
    monkeypatch.setenv("XCOM_OUT", str(tmp_path))

    with (
        patch.object(mod1, "get_conn"),
        patch.object(mod1, "create_table"),
        patch.object(mod1, "run_check_latest", return_value={}),
        patch.object(mod1, "insert_record"),
        patch.object(mod1, "pickle_and_dump", side_effect=OSError),
        pytest.raises(ValueError, match="Failed to pickle"),
    ):
        mod1.main()


@pytest.mark.parametrize(
    "inserted, status",
    [
        (3, "is_new_file"),
        (0, "is_dupe_file"),
        (4, "is_failed"),
    ],
)
def test_csv_main(monkeypatch, tmp_path, inserted, status):
    monkeypatch.setenv("RUN_ID", "test-run")
    monkeypatch.setenv("XCOM_OUT", str(tmp_path))
    monkeypatch.setenv("MANIFEST", "{}")
    monkeypatch.setenv("CSV_DOWNLOAD_PATH", str(tmp_path))
    monkeypatch.setenv("CSV_PERM_PATH", str(tmp_path))

    with (
        patch.object(mod2, "get_conn"),
        patch.object(mod2, "download", new_callable=MagicMock),
        patch.object(mod2, "run", return_value=([], [])),
        patch.object(mod2, "validate", return_value=[Path("test.csv")]),
        patch.object(mod2, "load_to_s3"),
        patch.object(mod2, "archive", return_value=inserted),
        patch.object(mod2, "pickle_and_dump") as dump,
        patch.object(mod2.os, "replace"),
    ):
        mod2.main()
        assert dump.call_args.args[0]["status"] == status


def test_csv_main_failure(monkeypatch, tmp_path):
    monkeypatch.setenv("RUN_ID", "test-run")
    monkeypatch.setenv("XCOM_OUT", str(tmp_path))
    monkeypatch.setenv("MANIFEST", "{}")
    monkeypatch.setenv("CSV_DOWNLOAD_PATH", str(tmp_path))
    monkeypatch.setenv("CSV_PERM_PATH", str(tmp_path))

    with (
        patch.object(mod2, "get_conn") as conn,
        patch.object(mod2, "download", new_callable=MagicMock),
        patch.object(mod2, "run", return_value=([], [])),
        patch.object(mod2, "validate", return_value=[]),
        patch.object(mod2, "load_to_s3"),
        patch.object(mod2, "archive", return_value=3),
        patch.object(mod2, "pickle_and_dump", side_effect=OSError),
        pytest.raises(OSError),
    ):
        mod2.main()

    conn.return_value.__enter__.return_value.connection.rollback.assert_called_once()
