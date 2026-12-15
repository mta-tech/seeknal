"""Tests for the upload_to_s3 tool — CSV build, presigned-URL flow, pending_upload.

httpx calls are mocked so the tests run without iba-storage / SeaweedFS.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import duckdb
import pytest

from seeknal.ask.agents.tools._context import ToolContext, set_tool_context
from seeknal.ask.agents.tools.upload_to_s3 import upload_to_s3


class _REPLStub:
    def __init__(self) -> None:
        self.conn = duckdb.connect(":memory:")

    def execute_oneshot(self, sql: str, limit=None):
        if limit is not None:
            sql = f"SELECT * FROM ({sql}) AS _q LIMIT {int(limit)}"
        result = self.conn.execute(sql)
        if not result.description:
            return [], []
        cols = [d[0] for d in result.description]
        return cols, result.fetchall()


@pytest.fixture
def ctx(tmp_path: Path) -> ToolContext:
    repl = _REPLStub()
    repl.conn.execute("CREATE TABLE data AS SELECT i AS id, 'n' || i AS v FROM generate_series(0, 4) AS t(i)")
    ctx = ToolContext(
        repl=repl,
        artifact_discovery=MagicMock(),
        project_path=tmp_path,
        sql_timeout_seconds=0,
        request_limit=100,
        # Storage connectivity injected here exactly like a real session
        # (agent.py resolves these once at init and sets them on ToolContext);
        # upload_to_s3 never reads os.environ itself. See
        # test_upload_storage_unreachable_returns_error for the unset path.
        iba_storage_presign_url="http://storage/presign",
        iba_storage_api_key="test-key",
    )
    set_tool_context(ctx)
    return ctx


def _presign_response() -> dict:
    return {
        "upload_url": "http://storage/put/abc",
        "upload_url_expires_at": 1900000000,
        "download_url": "http://storage/get/abc/file.csv",
        "download_url_expires_at": 1900000000,
        "object_name": "csv-exports/abc/file.csv",
    }


def _mock_response(json_body: dict):
    resp = MagicMock()
    resp.json.return_value = json_body
    resp.raise_for_status.return_value = None
    return resp


SQL = "SELECT id, v FROM data"


def test_upload_sets_pending_upload_with_server_expiry(ctx):
    presign = _mock_response(_presign_response())
    put = MagicMock()
    put.raise_for_status.return_value = None
    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign), patch(
        "seeknal.ask.agents.tools.upload_to_s3.httpx.put", return_value=put
    ):
        out = upload_to_s3("file.csv", SQL)
    assert "Upload complete" in out
    assert ctx.pending_upload is not None
    # Mode 1 filenames are now derived from the user's question (falls back
    # to the SQL's table name when no question is set, as here) rather than
    # passed through verbatim — see test_filename_derived_from_question
    # below for the question-set case.
    assert ctx.pending_upload["file_name"].startswith("data-")
    assert ctx.pending_upload["file_name"].endswith(".csv")
    # expires_at must be sourced from the server's download_url_expires_at (ISO).
    assert ctx.pending_upload["object_name"] == "csv-exports/abc/file.csv"
    assert ctx.pending_upload["expires_at"].startswith("2030")  # 1900000000 ~ 2030-03


def test_filename_derived_from_question(ctx):
    """Mode 1 prefers a slug of ctx.current_question over the passed filename."""
    ctx.current_question = "What was the monthly trend last year?"
    presign = _mock_response(_presign_response())
    put = MagicMock()
    put.raise_for_status.return_value = None
    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign), patch(
        "seeknal.ask.agents.tools.upload_to_s3.httpx.put", return_value=put
    ):
        upload_to_s3("ignored-name.csv", SQL)
    file_name = ctx.pending_upload["file_name"]
    assert file_name.startswith("what-was-the-monthly-trend-last-year-")
    assert file_name.endswith(".csv")


def test_upload_storage_unreachable_returns_error(ctx):
    import httpx as _httpx

    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", side_effect=_httpx.RequestError("boom")):
        out = upload_to_s3("file.csv", SQL)
    assert "Storage unavailable" in out
    assert ctx.pending_upload is None


def test_upload_empty_result_returns_nothing(ctx):
    repl = ctx.repl
    repl.conn.execute("CREATE TABLE empty AS SELECT * FROM data WHERE 1=0")
    out = upload_to_s3("file.csv", "SELECT * FROM empty")
    assert "No rows" in out
    assert ctx.pending_upload is None


def test_upload_no_domain_strings():
    # Grep contract: the tool must contain no BPOM/domain terms as standalone
    # words. (Word boundaries avoid false positives like "erba" inside "verbatim".)
    import re

    import seeknal.ask.agents.tools.upload_to_s3 as m

    src = open(m.__file__).read()
    for bad in ("bpom", "erba", "trader_id", "tanggal_bayar"):
        assert not re.search(rf"\b{re.escape(bad)}\b", src, re.IGNORECASE), (
            f"domain term {bad!r} found in upload_to_s3.py"
        )


# ── r4: dual-mode (sql= | data=+columns=) ──────────────────────────────────


def test_upload_data_mode_builds_csv_and_sets_pending_upload(ctx):
    """T2: Mode 2 — agent provides computed rows + columns directly.

    Mirrors the forecast-points use case: forecast.points are computed by the
    engine, not SQL-queryable, so the agent must be able to pass them straight
    to upload_to_s3 instead of going through a SQL round-trip.
    """
    presign = _mock_response(_presign_response())
    put = MagicMock()
    put.raise_for_status.return_value = None

    forecast_points = [
        ["2026-07-01", 5890, 5100, 6680, 4800, 6980],
        ["2026-08-01", 5890, 4952, 6828, 4598, 7182],
        ["2026-09-01", 5890, 4824, 6956, 4430, 7350],
    ]
    cols = ["period", "point", "lower_80", "upper_80", "lower_95", "upper_95"]

    captured_put_bytes = []

    def _capture_put(url, content=None, **kw):
        captured_put_bytes.append(content)
        m = MagicMock()
        m.raise_for_status.return_value = None
        return m

    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign), patch(
        "seeknal.ask.agents.tools.upload_to_s3.httpx.put", side_effect=_capture_put
    ):
        out = upload_to_s3("forecast-2026-07.csv", data=forecast_points, columns=cols)

    assert "Upload complete" in out
    assert ctx.pending_upload is not None
    assert ctx.pending_upload["file_name"] == "forecast-2026-07.csv"
    assert ctx.pending_upload["file_size"] > 0

    # Verify the CSV actually contains the provided rows + header (not a SQL
    # execution, not empty). This is the byte stream PUT to SeaweedFS.
    csv_text = captured_put_bytes[0].decode("utf-8")
    assert "period,point,lower_80,upper_80,lower_95,upper_95" in csv_text
    assert "2026-07-01,5890,5100,6680,4800,6980" in csv_text
    assert "2026-09-01" in csv_text


def test_upload_data_mode_no_sql_call(ctx):
    """T2b: Mode 2 must NOT touch the SQL layer — no DuckDB execution.

    The whole point of data mode is that the agent already has the rows
    (computed in-process). Calling _execute_oneshot_with_timeout would fail
    or be wasteful. Verify by spying on ctx.repl.execute_oneshot.
    """
    presign = _mock_response(_presign_response())
    put = MagicMock()
    put.raise_for_status.return_value = None

    ctx.repl.execute_oneshot = MagicMock(return_value=([], []))

    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign), patch(
        "seeknal.ask.agents.tools.upload_to_s3.httpx.put", return_value=put
    ):
        upload_to_s3("f.csv", data=[[1, 2], [3, 4]], columns=["a", "b"])

    ctx.repl.execute_oneshot.assert_not_called()


def test_upload_missing_both_modes_returns_kesalahan(ctx):
    """T3: calling upload_to_s3(filename) without sql= or data= → clear Kesalahan."""
    out = upload_to_s3("file.csv")
    assert "## Kesalahan" in out
    assert "missing data source" in out.lower() or "missing" in out.lower()
    assert ctx.pending_upload is None


def test_upload_conflicting_modes_returns_kesalahan(ctx):
    """T3b: providing BOTH sql= and data= → clear Kesalahan (mutually exclusive)."""
    out = upload_to_s3("file.csv", sql="SELECT 1", data=[[1]], columns=["a"])
    assert "## Kesalahan" in out
    assert "conflict" in out.lower() or "mutually" in out.lower()
    assert ctx.pending_upload is None


def test_upload_data_mode_missing_columns_returns_kesalahan(ctx):
    """T3c: data= without columns= → Kesalahan with the fix."""
    out = upload_to_s3("file.csv", data=[[1, 2]])
    assert "## Kesalahan" in out
    assert "columns" in out.lower()
    assert ctx.pending_upload is None


def test_upload_data_mode_jagged_row_returns_kesalahan(ctx):
    """T3d: rows with mismatched lengths → Kesalahan (reject malformed CSV early)."""
    out = upload_to_s3(
        "file.csv",
        data=[[1, 2], [3, 4], [5]],  # third row has 1 cell, not 2
        columns=["a", "b"],
    )
    assert "## Kesalahan" in out
    assert "row 2" in out  # 0-indexed
    assert ctx.pending_upload is None


def test_upload_data_mode_empty_rows_returns_nothing(ctx):
    """T3e: data=[] → no rows to export, no PUT, no pending_upload."""
    out = upload_to_s3("file.csv", data=[], columns=["a"])
    assert "No rows" in out
    assert ctx.pending_upload is None


def test_upload_sql_mode_exports_all_rows_no_5000_cap(ctx):
    """CSV export row-limit fix (2026-08-03): Mode 1 exports EVERY row.

    Regression guard for the removal of _CSV_EXPORT_ROW_LIMIT. A query
    producing >5000 rows must land in the exported CSV in full — the tool now
    passes limit=None to _execute_oneshot_with_timeout (repl.py only wraps
    LIMIT when a non-None limit is given).
    """
    repl = ctx.repl
    repl.conn.execute(
        "CREATE TABLE big AS SELECT i AS id, 'row-' || i AS v "
        "FROM generate_series(0, 11999) AS t(i)"
    )
    presign = _mock_response(_presign_response())
    captured_put_bytes = []

    def _capture_put(url, content=None, **kw):
        captured_put_bytes.append(content)
        m = MagicMock()
        m.raise_for_status.return_value = None
        return m

    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign), patch(
        "seeknal.ask.agents.tools.upload_to_s3.httpx.put", side_effect=_capture_put
    ):
        out = upload_to_s3("big.csv", "SELECT id, v FROM big")

    assert "Upload complete" in out
    csv_text = captured_put_bytes[0].decode("utf-8")
    lines = [ln for ln in csv_text.splitlines() if ln]
    # Header + all 12000 rows — NOT truncated at 5000.
    assert len(lines) == 12001, f"expected 12001 lines, got {len(lines)}"
    assert lines[0] == "id,v"
    assert lines[1] == "0,row-0"
    assert lines[-1] == "11999,row-11999"
    assert ctx.pending_upload["file_size"] == len(csv_text.encode("utf-8"))


# ── Mode 3 (file_path): binary upload of a project-local file ──────────────

XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def _make_file(tmp_path: Path, rel: str, payload: bytes) -> Path:
    p = tmp_path / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(payload)
    return p


def _run_file_upload(ctx, tmp_path: Path, rel: str, payload: bytes, filename: str):
    _make_file(tmp_path, rel, payload)
    presign = _mock_response(_presign_response())
    put = _mock_response({"ok": True})
    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign) as mp, \
         patch("seeknal.ask.agents.tools.upload_to_s3.httpx.put", return_value=put) as mpu:
        result = upload_to_s3(filename, file_path=rel)
    return result, mp, mpu, payload


def test_upload_file_mode_xlsx_presign_put_and_pending_upload(ctx, tmp_path):
    payload = b"PK\x03\x04fake-xlsx-bytes"
    result, mp, mpu, payload = _run_file_upload(
        ctx, tmp_path, "target/exports/report-2026-11.xlsx",
        payload, "report-2026-11.xlsx",
    )
    assert result.startswith("Upload complete.")
    # presign carries the extension-derived content type, not the CSV default
    assert mp.call_args.kwargs["json"]["content_type"] == XLSX_MIME
    assert mp.call_args.kwargs["json"]["filename"] == (
        "report-2026-11.xlsx"
    )
    # PUT streams the raw bytes with the same content type
    assert mpu.call_args.kwargs["headers"] == {"Content-Type": XLSX_MIME}
    assert mpu.call_args.kwargs["content"] == payload
    # pending_upload: model-provided filename is honored in Mode 3 (no
    # question-slug override), size = actual bytes
    assert ctx.pending_upload["file_name"] == (
        "report-2026-11.xlsx"
    )
    assert ctx.pending_upload["file_size"] == len(payload)
    assert ctx.pending_upload["expires_at"]  # verbatim server expiry, ISO 8601


def test_upload_file_mode_csv_keeps_text_csv(ctx, tmp_path):
    result, mp, mpu, payload = _run_file_upload(
        ctx, tmp_path, "exports/data.csv", b"a,b\n1,2\n", "data.csv",
    )
    assert result.startswith("Upload complete.")
    assert mp.call_args.kwargs["json"]["content_type"] == "text/csv"
    assert mpu.call_args.kwargs["headers"] == {"Content-Type": "text/csv"}


def test_upload_file_mode_defaults_name_to_basename(ctx, tmp_path):
    result, mp, mpu, _ = _run_file_upload(
        ctx, tmp_path, "target/exports/report.xlsx", b"PK\x03\x04x", "",
    )
    assert result.startswith("Upload complete.")
    assert ctx.pending_upload["file_name"] == "report.xlsx"


def test_upload_file_mode_rejects_path_escape(ctx, tmp_path):
    # File exists OUTSIDE the project root — must never be readable.
    outside = tmp_path.parent / "outside-secret.xlsx"
    outside.write_bytes(b"secret")
    try:
        result = upload_to_s3("x.xlsx", file_path=str(outside))
        assert result.startswith("## Kesalahan")
        assert "di luar project" in result
        assert ctx.pending_upload is None
    finally:
        outside.unlink(missing_ok=True)


def test_upload_file_mode_rejects_relative_traversal(ctx, tmp_path):
    result = upload_to_s3("x.xlsx", file_path="../outside.xlsx")
    assert result.startswith("## Kesalahan")
    assert ctx.pending_upload is None


def test_upload_file_mode_rejects_missing_file(ctx, tmp_path):
    result = upload_to_s3("x.xlsx", file_path="target/exports/not-here.xlsx")
    assert result.startswith("## Kesalahan")
    assert "tidak ditemukan" in result
    assert ctx.pending_upload is None


def test_upload_file_mode_rejects_unsupported_extension(ctx, tmp_path):
    _make_file(tmp_path, "notes.txt", b"hello")
    result = upload_to_s3("notes.txt", file_path="notes.txt")
    assert result.startswith("## Kesalahan")
    assert "ekstensi" in result
    assert ctx.pending_upload is None


def test_upload_file_mode_rejects_oversize(ctx, tmp_path):
    import seeknal.ask.agents.tools.upload_to_s3 as m

    _make_file(tmp_path, "big.xlsx", b"x" * 8)
    with patch.object(m, "FILE_MODE_MAX_BYTES", 4):
        result = upload_to_s3("big.xlsx", file_path="big.xlsx")
    assert result.startswith("## Kesalahan")
    assert ctx.pending_upload is None


def test_upload_file_mode_conflict_with_sql_and_data(ctx, tmp_path):
    _make_file(tmp_path, "report.xlsx", b"PK\x03\x04x")
    result = upload_to_s3("report.xlsx", sql=SQL, file_path="report.xlsx")
    assert result.startswith("## Kesalahan")
    assert "mutually exclusive" in result
    result = upload_to_s3("report.xlsx", data=[[1, 2]], columns=["a", "b"],
                          file_path="report.xlsx")
    assert result.startswith("## Kesalahan")
    assert ctx.pending_upload is None


def test_upload_file_mode_accepts_absolute_path_inside_project(ctx, tmp_path):
    p = _make_file(tmp_path, "target/exports/abs.csv", b"a\n1\n")
    presign = _mock_response(_presign_response())
    put = _mock_response({"ok": True})
    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign), \
         patch("seeknal.ask.agents.tools.upload_to_s3.httpx.put", return_value=put) as mpu:
        result = upload_to_s3("abs.csv", file_path=str(p))
    assert result.startswith("Upload complete.")
    assert mpu.call_args.kwargs["content"] == b"a\n1\n"


def test_upload_file_mode_traversal_inside_path_never_reads_outside(ctx, tmp_path):
    # ``..`` is stripped by the shared validator, so this resolves to
    # <project>/target/outside.xlsx (absent) — never to the real outside file.
    outside = tmp_path.parent / "outside.xlsx"
    outside.write_bytes(b"secret")
    try:
        with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post") as mp:
            result = upload_to_s3("x.xlsx", file_path="target/../../outside.xlsx")
        assert result.startswith("## Kesalahan")
        mp.assert_not_called()
        assert ctx.pending_upload is None
    finally:
        outside.unlink(missing_ok=True)


def test_upload_file_mode_rejects_symlink_escape(ctx, tmp_path):
    outside = tmp_path.parent / "outside-link-target.xlsx"
    outside.write_bytes(b"secret")
    link = tmp_path / "target" / "link.xlsx"
    link.parent.mkdir(parents=True, exist_ok=True)
    link.symlink_to(outside)
    try:
        result = upload_to_s3("link.xlsx", file_path="target/link.xlsx")
        assert result.startswith("## Kesalahan")
        assert "di luar project" in result
        assert ctx.pending_upload is None
    finally:
        outside.unlink(missing_ok=True)


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("report.csv", "report.csv.xlsx"),  # never download xlsx bytes as .csv
        ("Laporan Bulanan", "Laporan Bulanan.xlsx"),  # no extension given
        ("Laporan v1.2", "Laporan v1.2.xlsx"),  # dotted name, not an extension
        ("REPORT.XLSX", "REPORT.XLSX"),  # already right, case-insensitive
    ],
)
def test_upload_file_mode_appends_file_extension_to_name(ctx, tmp_path, filename, expected):
    result, mp, _mpu, _ = _run_file_upload(
        ctx, tmp_path, "target/exports/report.xlsx", b"PK\x03\x04x", filename,
    )
    assert result.startswith("Upload complete.")
    assert mp.call_args.kwargs["json"]["filename"] == expected
    assert ctx.pending_upload["file_name"] == expected


def test_upload_file_mode_rejects_empty_file(ctx, tmp_path):
    _make_file(tmp_path, "target/exports/empty.csv", b"")
    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post") as mp:
        result = upload_to_s3("empty.csv", file_path="target/exports/empty.csv")
    assert result.startswith("## Kesalahan")
    assert "kosong" in result
    mp.assert_not_called()
    assert ctx.pending_upload is None


def test_upload_file_mode_refused_when_governance_gate_active(ctx, tmp_path):
    _make_file(tmp_path, "target/exports/report.xlsx", b"PK\x03\x04x")
    with patch(
        "seeknal.integrations.atlas_governance.create_governance_gate_from_env",
        return_value=MagicMock(),
    ), patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post") as mp:
        result = upload_to_s3("report.xlsx", file_path="target/exports/report.xlsx")
    assert result.startswith("## Kesalahan")
    assert "governance" in result
    mp.assert_not_called()
    assert ctx.pending_upload is None


def test_upload_file_mode_put_failure_says_upload_not_csv(ctx, tmp_path):
    import httpx

    _make_file(tmp_path, "target/exports/report.xlsx", b"PK\x03\x04x")
    presign = _mock_response(_presign_response())
    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign), \
         patch(
             "seeknal.ask.agents.tools.upload_to_s3.httpx.put",
             side_effect=httpx.ConnectError("down"),
         ):
        result = upload_to_s3("report.xlsx", file_path="target/exports/report.xlsx")
    assert result == "Upload failed: storage endpoint unreachable (ConnectError)."


def test_upload_sql_mode_put_failure_keeps_csv_wording(ctx):
    import httpx

    presign = _mock_response(_presign_response())
    with patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign), \
         patch(
             "seeknal.ask.agents.tools.upload_to_s3.httpx.put",
             side_effect=httpx.ConnectError("down"),
         ):
        result = upload_to_s3("file.csv", SQL)
    assert result == "CSV upload failed: storage endpoint unreachable (ConnectError)."
