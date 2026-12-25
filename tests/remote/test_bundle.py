"""Tests for seeknal remote bundle builder."""

# Hermetic test environment: set UTC timezone before importing seeknal so pendulum does not inspect /etc/localtime
import pendulum
pendulum.set_local_timezone(pendulum.timezone("UTC"))

import gzip
import hashlib
import io
import os
from pathlib import Path
import tarfile
import time
import unicodedata

import pytest

from seeknal.remote._contracts.errors import ContractError
from seeknal.remote.bundle import (
    BundleError,
    build_manifest_for,
    collect,
    read_project_name,
    scan,
    write_bundle,
)


def _init_project(root: Path, name: str = "my-project") -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "seeknal_project.yml").write_text(f"name: {name}\nversion: 1\n", encoding="utf-8")
    seeknal_dir = root / "seeknal"
    seeknal_dir.mkdir(parents=True, exist_ok=True)
    (seeknal_dir / "models").mkdir(parents=True, exist_ok=True)
    (seeknal_dir / "models" / "users.py").write_text("print('users')\n", encoding="utf-8")
    (seeknal_dir / "models" / "orders.sql").write_text("SELECT 1;\n", encoding="utf-8")


def test_bundle_determinism(tmp_path: Path):
    proj_a = tmp_path / "proj_a"
    proj_b = tmp_path / "proj_b"

    long_non_ascii_rel = (
        "seeknal/models/café_résumé_very_long_path_segment_that_exceeds_one_hundred_bytes_in_total_length.py"
    )

    old_umask = os.umask(0o022)
    try:
        proj_a.mkdir()
        (proj_a / "seeknal").mkdir()
        (proj_a / "seeknal" / "models").mkdir()
        (proj_a / "seeknal" / "b.py").write_text("# file b\n", encoding="utf-8")
        (proj_a / "seeknal_project.yml").write_text("name: test-proj\n", encoding="utf-8")
        (proj_a / "seeknal" / "a.sql").write_text("SELECT 'a';\n", encoding="utf-8")
        (proj_a / long_non_ascii_rel).write_text("# long path\n", encoding="utf-8")
    finally:
        os.umask(old_umask)

    old_umask = os.umask(0o077)
    try:
        proj_b.mkdir()
        (proj_b / "seeknal").mkdir()
        (proj_b / "seeknal" / "models").mkdir()
        (proj_b / long_non_ascii_rel).write_text("# long path\n", encoding="utf-8")
        (proj_b / "seeknal" / "a.sql").write_text("SELECT 'a';\n", encoding="utf-8")
        (proj_b / "seeknal_project.yml").write_text("name: test-proj\n", encoding="utf-8")
        (proj_b / "seeknal" / "b.py").write_text("# file b\n", encoding="utf-8")
    finally:
        os.umask(old_umask)

    os.utime(proj_a / "seeknal_project.yml", (10000, 10000))
    os.utime(proj_a / "seeknal" / "a.sql", (20000, 20000))
    os.utime(proj_a / "seeknal" / "b.py", (30000, 30000))
    os.utime(proj_a / long_non_ascii_rel, (40000, 40000))

    os.utime(proj_b / "seeknal_project.yml", (50000000, 50000000))
    os.utime(proj_b / "seeknal" / "a.sql", (60000000, 60000000))
    os.utime(proj_b / "seeknal" / "b.py", (70000000, 70000000))
    os.utime(proj_b / long_non_ascii_rel, (80000000, 80000000))

    out_a = tmp_path / "bundle_a.tar.gz"
    out_b = tmp_path / "bundle_b.tar.gz"

    res_a = write_bundle(proj_a, out_a)
    res_b = write_bundle(proj_b, out_b)

    assert res_a["bundle_sha256"] == res_b["bundle_sha256"]
    assert res_a["manifest"] == res_b["manifest"]
    assert out_a.read_bytes() == out_b.read_bytes()


def test_archive_shape(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="shape-proj")

    script_path = proj / "seeknal" / "models" / "users.py"
    script_path.chmod(0o755)

    out_bundle = tmp_path / "bundle.tar.gz"
    res = write_bundle(proj, out_bundle)

    raw_bytes = out_bundle.read_bytes()

    assert raw_bytes[0:2] == b"\x1f\x8b", "Gzip magic mismatch"
    assert raw_bytes[2] == 8, "Gzip compression method not deflate"
    flags = raw_bytes[3]
    assert (flags & 0x08) == 0, "Gzip header should not contain original filename"
    mtime = int.from_bytes(raw_bytes[4:8], "little")
    assert mtime == 0, "Gzip header mtime must be 0"

    # Check file mode was set to 0o644
    assert (os.stat(out_bundle).st_mode & 0o777) == 0o644

    manifest = res["manifest"]
    with gzip.GzipFile(fileobj=io.BytesIO(raw_bytes), mode="rb") as gz:
        with tarfile.open(fileobj=gz, mode="r", format=tarfile.PAX_FORMAT) as tar:
            members = tar.getmembers()
            assert len(members) == len(manifest["files"]) + 1

            first = members[0]
            assert first.name == "seeknal-bundle.json"
            assert first.uid == 0
            assert first.gid == 0
            assert first.uname == ""
            assert first.gname == ""
            assert first.mtime == 0
            assert first.type == tarfile.REGTYPE
            assert first.mode == 0o644

            manifest_content = tar.extractfile(first).read()
            import json
            parsed = json.loads(manifest_content.decode("utf-8"))
            assert parsed == manifest

            for idx, rec in enumerate(manifest["files"]):
                m = members[idx + 1]
                assert m.name == rec["path"]
                assert m.uid == 0
                assert m.gid == 0
                assert m.uname == ""
                assert m.gname == ""
                assert m.mtime == 0
                assert m.type == tarfile.REGTYPE
                assert oct(m.mode) == oct(int(rec["mode"], 8))

                content = tar.extractfile(m).read()
                assert len(content) == rec["size"]
                assert hashlib.sha256(content).hexdigest() == rec["sha256"]


def test_bundle_exclusions(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="exclude-proj")

    (proj / "README.md").write_text("# Project Docs\n", encoding="utf-8")
    docs_dir = proj / "docs"
    docs_dir.mkdir()
    (docs_dir / "index.md").write_text("# Index\n", encoding="utf-8")
    (docs_dir / "api.html").write_text("<h1>API</h1>\n", encoding="utf-8")
    (proj / "seeknal" / "x.json").write_text('{"foo": 1}\n', encoding="utf-8")

    out_bundle = tmp_path / "bundle.tar.gz"
    res = write_bundle(proj, out_bundle)

    manifest_paths = [f["path"] for f in res["manifest"]["files"]]
    assert "seeknal_project.yml" in manifest_paths
    assert "seeknal/models/users.py" in manifest_paths

    assert "README.md" not in manifest_paths
    assert "docs/index.md" not in manifest_paths
    assert "docs/api.html" not in manifest_paths
    assert "seeknal/x.json" not in manifest_paths


def test_bundle_denied_all_classes(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="denied-proj")

    data_dir = proj / "seeknal" / "data"
    data_dir.mkdir()
    (data_dir / "users.csv").write_text("id,name\n1,alice\n", encoding="utf-8")

    (proj / ".env").write_text("KEY=val\n", encoding="utf-8")
    (proj / "profiles.yml").write_text("profile: dev\n", encoding="utf-8")
    (proj / "seeknal" / "cert.pem").write_text("fake_pem\n", encoding="utf-8")
    (proj / "seeknal" / "server.key").write_text("fake_key\n", encoding="utf-8")
    (proj / "seeknal" / "identity.p12").write_bytes(b"p12bytes")
    (proj / "seeknal" / "id_rsa").write_text("fake_ssh\n", encoding="utf-8")
    (proj / "seeknal" / "local.duckdb").write_bytes(b"duckdb")

    nested_seeknal = proj / "seeknal" / ".seeknal"
    nested_seeknal.mkdir()
    (nested_seeknal / "x").write_text("nested\n", encoding="utf-8")

    nested_target = proj / "seeknal" / "target"
    nested_target.mkdir()
    (nested_target / "x.sql").write_text("SELECT 1;\n", encoding="utf-8")

    with pytest.raises(BundleError) as exc_info:
        collect(proj)

    err = exc_info.value
    assert err.code == "bundle_denied"

    expected_pairs = [
        (".env", "forbidden_file"),
        ("profiles.yml", "forbidden_file"),
        ("seeknal/.seeknal/x", "forbidden_file"),
        ("seeknal/cert.pem", "forbidden_file"),
        ("seeknal/data/users.csv", "data_file"),
        ("seeknal/id_rsa", "forbidden_file"),
        ("seeknal/identity.p12", "forbidden_file"),
        ("seeknal/local.duckdb", "forbidden_file"),
        ("seeknal/server.key", "forbidden_file"),
    ]

    actual_pairs = [(p["path"], p["reason"]) for p in err.problems]
    assert actual_pairs == expected_pairs

    data_probs = [p for p in err.problems if p["reason"] == "data_file"]
    for dp in data_probs:
        assert dp.get("hint") == "load this into Iceberg or read it via a connection"


def test_d25_silent_pruning(tmp_path: Path, capsys):
    proj = tmp_path / "d25_proj"
    _init_project(proj, name="d25-proj")

    (proj / "target").mkdir()
    (proj / "target" / "compiled.sql").write_text("SELECT 1;\n", encoding="utf-8")
    (proj / ".seeknal").mkdir()
    (proj / ".seeknal" / "cache.db").write_text("db\n", encoding="utf-8")

    # .git as directory and .git worktree pointer as file
    (proj / ".git").mkdir()
    (proj / ".git" / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    (proj / ".venv").mkdir()
    (proj / ".venv" / "pyvenv.cfg").write_text("home = ...\n", encoding="utf-8")
    (proj / "seeknal" / "__pycache__").mkdir()
    (proj / "seeknal" / "__pycache__" / "foo.pyc").write_bytes(b"pyc")
    (proj / "seeknal" / "models" / "__PYCACHE__").mkdir()
    (proj / "seeknal" / "models" / "__PYCACHE__" / "bar.pyc").write_bytes(b"pyc")

    # seeknal/target/x.sql is allowed per contract
    nested_target = proj / "seeknal" / "target"
    nested_target.mkdir()
    (nested_target / "x.sql").write_text("SELECT 'nested_target';\n", encoding="utf-8")

    records = collect(proj)
    captured = capsys.readouterr()

    # Exactly ONE line printed to stderr
    err_lines = [line for line in captured.err.splitlines() if line.strip()]
    assert len(err_lines) == 1
    assert "seeknal: pruned 6 local-only trees" in err_lines[0]
    assert ".git x1" in err_lines[0]
    assert ".seeknal x1" in err_lines[0]
    assert ".venv x1" in err_lines[0]
    assert "__pycache__ x2" in err_lines[0]
    assert "target x1" in err_lines[0]

    record_paths = [r["path"] for r in records]
    assert not any(p.startswith(("target", ".seeknal", ".git", ".venv")) for p in record_paths)
    assert not any("__pycache__" in p.lower() for p in record_paths)
    # seeknal/target/x.sql appears in the records
    assert "seeknal/target/x.sql" in record_paths


def test_d25_file_git_and_hard_deny(tmp_path: Path, capsys):
    proj = tmp_path / "d25_hard_proj"
    _init_project(proj, name="d25-hard-proj")

    # .git as a file (worktree pointer)
    (proj / ".git").write_text("gitdir: ../.git/worktrees/wt\n", encoding="utf-8")
    (proj / "target").mkdir()
    (proj / "target" / "ignored.sql").write_text("SELECT 1;\n", encoding="utf-8")

    # Hard-denied files
    (proj / "seeknal" / "data.csv").write_text("1,2\n", encoding="utf-8")
    (proj / ".env").write_text("A=B\n", encoding="utf-8")

    with pytest.raises(BundleError) as exc_info:
        collect(proj)

    captured = capsys.readouterr()
    err_lines = [line for line in captured.err.splitlines() if line.strip()]
    assert len(err_lines) == 1
    assert "seeknal: pruned 2 local-only trees (.git x1, target x1)" in err_lines[0]

    err = exc_info.value
    assert err.code == "bundle_denied"
    expected_pairs = [
        (".env", "forbidden_file"),
        ("seeknal/data.csv", "data_file"),
    ]
    actual_pairs = [(p["path"], p["reason"]) for p in err.problems]
    assert actual_pairs == expected_pairs


def test_problem_severity_precedence(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="prec-proj")

    target = proj / "seeknal" / "models" / "users.py"
    link = proj / "seeknal" / "link.py"
    os.symlink(target, link)

    (proj / "seeknal" / "data.csv").write_text("a,b\n", encoding="utf-8")

    fifo_path = proj / "seeknal" / "my_fifo"
    try:
        os.mkfifo(fifo_path)
        has_fifo = True
    except (AttributeError, OSError):
        has_fifo = False

    with pytest.raises(BundleError) as exc_info:
        collect(proj)

    err = exc_info.value
    assert err.code == "symlink_not_allowed"

    expected1 = [
        ("seeknal/data.csv", "data_file"),
        ("seeknal/link.py", "symlink_not_allowed"),
    ]
    if has_fifo:
        expected1.append(("seeknal/my_fifo", "not_regular_file"))
    expected1.sort(key=lambda x: x[0])
    actual1 = [(p["path"], p["reason"]) for p in err.problems]
    assert actual1 == expected1

    link.unlink()
    if has_fifo:
        with pytest.raises(BundleError) as exc_info2:
            collect(proj)
        assert exc_info2.value.code == "not_regular_file"
        expected2 = [
            ("seeknal/data.csv", "data_file"),
            ("seeknal/my_fifo", "not_regular_file"),
        ]
        expected2.sort(key=lambda x: x[0])
        actual2 = [(p["path"], p["reason"]) for p in exc_info2.value.problems]
        assert actual2 == expected2


def test_seeknalignore_behavior(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="ignore-proj")

    (proj / "seeknal" / "ignored.py").write_text("# ignored\n", encoding="utf-8")
    (proj / "seeknal" / "data.csv").write_text("a,b\n1,2\n", encoding="utf-8")

    (proj / ".seeknalignore").write_text(
        "# Comments should be ignored\nseeknal/ignored.py\nseeknal/data.csv\n",
        encoding="utf-8",
    )

    with pytest.raises(BundleError) as exc_info:
        collect(proj)
    assert exc_info.value.code == "bundle_denied"
    assert any(p["path"] == "seeknal/data.csv" for p in exc_info.value.problems)

    (proj / "seeknal" / "data.csv").unlink()
    records = collect(proj)
    paths = [r["path"] for r in records]
    assert "seeknal/ignored.py" not in paths
    assert "seeknal/models/users.py" in paths

    # Invalid UTF-8 in .seeknalignore
    (proj / ".seeknalignore").write_bytes(b"\xff\xfe\x00")
    with pytest.raises(BundleError) as exc_info:
        collect(proj)
    assert exc_info.value.code == "seeknalignore_invalid"

    # Symlink .seeknalignore raises symlink_not_allowed
    (proj / ".seeknalignore").unlink()
    target_ignore = tmp_path / "actual_ignore"
    target_ignore.write_text("*.tmp\n", encoding="utf-8")
    os.symlink(target_ignore, proj / ".seeknalignore")
    with pytest.raises(BundleError) as exc_info:
        collect(proj)
    assert exc_info.value.code == "symlink_not_allowed"


def test_secret_scanner_pem(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="secret-pem")

    (proj / "seeknal" / "models" / "pem.py").write_text(
        "# header line 1\n# line 2\n-----BEGIN RSA PRIVATE KEY-----\nsecret_key_material\n",
        encoding="utf-8",
    )

    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)

    err = exc_info.value
    assert err.code == "secret_detected"
    assert len(err.problems) == 1
    assert err.problems[0]["line"] == 3
    assert err.problems[0]["path"] == "seeknal/models/pem.py"
    err_str = str(err)
    assert "secret_key_material" not in err_str


def test_secret_scanner_aws_key(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="secret-aws")

    secret_key = "AKIA" + "IOSFODNN7" + "EXAMPLE"
    (proj / "seeknal" / "models" / "aws.py").write_text(
        f"# AWS config\nAWS_KEY = '{secret_key}'\n",
        encoding="utf-8",
    )

    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)

    err = exc_info.value
    assert err.code == "secret_detected"
    assert err.problems[0]["line"] == 2
    assert secret_key not in str(err)


def test_secret_scanner_gcp_sa(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="secret-gcp")

    secret_val = "sensitive-private-key-12345"

    # 1. Plain double quotes
    (proj / "seeknal" / "models" / "gcp1.py").write_text(
        f'SA_JSON = """{{\n  "type": "service_account",\n  "project_id": "my-p",\n  "private_key": "{secret_val}"\n}}"""\n',
        encoding="utf-8",
    )
    with pytest.raises(BundleError) as exc1:
        build_manifest_for(proj)
    assert exc1.value.code == "secret_detected"
    assert exc1.value.problems[0]["line"] == 2
    assert secret_val not in str(exc1.value)
    (proj / "seeknal" / "models" / "gcp1.py").unlink()

    # 2. Plain single quotes
    (proj / "seeknal" / "models" / "gcp2.py").write_text(
        f"SA_JSON = '''{{\n  'type': 'service_account',\n  'project_id': 'my-p',\n  'private_key': '{secret_val}'\n}}'''\n",
        encoding="utf-8",
    )
    with pytest.raises(BundleError) as exc2:
        build_manifest_for(proj)
    assert exc2.value.code == "secret_detected"
    assert exc2.value.problems[0]["line"] == 2
    assert secret_val not in str(exc2.value)
    (proj / "seeknal" / "models" / "gcp2.py").unlink()

    # 3. Escaped quotes
    (proj / "seeknal" / "models" / "gcp3.py").write_text(
        f'SA_JSON = "\\\"type\\\": \\\"service_account\\\", \\\"project_id\\\": \\\"my-p\\\", \\\"private_key\\\": \\\"{secret_val}\\\""\n',
        encoding="utf-8",
    )
    with pytest.raises(BundleError) as exc3:
        build_manifest_for(proj)
    assert exc3.value.code == "secret_detected"
    assert exc3.value.problems[0]["line"] == 1
    assert secret_val not in str(exc3.value)
    (proj / "seeknal" / "models" / "gcp3.py").unlink()

    # 4. Doubly-escaped quotes
    doubly_content = (
        'SA_JSON = "{\\\\"type\\\\": \\\\"service_account\\\\", \\\\"private_key\\\\": \\\\"'
        + secret_val
        + '\\\\"}"\\n'
    )
    (proj / "seeknal" / "models" / "gcp4.py").write_text(
        doubly_content,
        encoding="utf-8",
    )
    with pytest.raises(BundleError) as exc4:
        build_manifest_for(proj)
    assert exc4.value.code == "secret_detected"
    assert exc4.value.problems[0]["line"] == 1
    assert secret_val not in str(exc4.value)
    (proj / "seeknal" / "models" / "gcp4.py").unlink()


def test_secret_scanner_yaml_keys(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="secret-yaml")

    secret_val = "super_secret_db_pass"
    (proj / "seeknal" / "models" / "config.yml").write_text(
        f"""db:
  user: admin
  password: {secret_val}
  empty_pass: ''
  null_pass: null
  tilde_pass: ~
  secret_map:
    nested: allowed
  empty_token: []
""",
        encoding="utf-8",
    )

    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)

    err = exc_info.value
    assert err.code == "secret_detected"
    assert len(err.problems) == 1
    assert err.problems[0]["line"] == 3
    assert secret_val not in str(err)


@pytest.mark.parametrize(
    "key",
    [
        "db_password",
        "DB-PASSWD",
        "client-secret",
        "oauth_token",
        "my_api_key",
        "ssh-private-key",
        "aws_access_key",
        "aws-secret-key",
        "app_client_secret",
        "service_credentials",
    ],
)
def test_secret_scanner_yaml_suffix_keys_rejected(tmp_path: Path, key: str):
    proj = tmp_path / "proj"
    _init_project(proj, name="secret-suffix")
    secret_val = "literal_secret_value"
    (proj / "seeknal" / "models" / "cfg.yml").write_text(
        f"{key}: {secret_val}\n",
        encoding="utf-8",
    )
    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)
    assert exc_info.value.code == "secret_detected"
    assert exc_info.value.problems[0]["line"] == 1
    assert secret_val not in str(exc_info.value)


def test_secret_scanner_yaml_env_references_allowed(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="env-refs")
    (proj / "seeknal" / "models" / "cfg.yml").write_text(
        "password: ${PG_PASSWORD}\n"
        'api_key: "{{ env:MY_API_KEY }}"\n'
        "dsn: postgresql://reader:${PG_PASSWORD}@db.example/app\n"
        "dsn_empty: postgresql://reader:@db.example/app\n"
        "dsn_env: MY_PG_DSN\n",
        encoding="utf-8",
    )
    manifest = build_manifest_for(proj)
    assert any(f["path"] == "seeknal/models/cfg.yml" for f in manifest["files"])


@pytest.mark.parametrize(
    "key",
    ["dsn", "url", "uri", "connection_string", "CONNECTION-STRING"],
)
def test_secret_scanner_yaml_connection_url_credentials_rejected(tmp_path: Path, key: str):
    proj = tmp_path / "proj"
    _init_project(proj, name="dsn-secret")
    pw = "hardcoded_pw_99"
    (proj / "seeknal" / "models" / "conn.yml").write_text(
        f"{key}: postgresql://alice:{pw}@db.example:5432/analytics\n",
        encoding="utf-8",
    )
    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)
    assert exc_info.value.code == "secret_detected"
    assert pw not in str(exc_info.value)


def test_secret_scanner_python_string_url_credentials(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="py-dsn")
    pw = "py_secret_pw"
    (proj / "seeknal" / "models" / "bad.py").write_text(
        f'URL = "redis://user:{pw}@cache.example:6379/0"\n',
        encoding="utf-8",
    )
    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)
    assert exc_info.value.code == "secret_detected"
    assert exc_info.value.problems[0]["line"] == 1
    assert pw not in str(exc_info.value)

    (proj / "seeknal" / "models" / "bad.py").write_text(
        'SAFE_URL = "postgresql://user:${PG_PASSWORD}@db.example/app"\n'
        'EMPTY_PW = "postgresql://user:@db.example/app"\n',
        encoding="utf-8",
    )
    build_manifest_for(proj)


def test_collect_and_write_bundle_use_nofollow_nonblock(tmp_path: Path):
    import errno
    from unittest.mock import patch
    from seeknal.remote.bundle import _open_regular_readonly

    proj = tmp_path / "proj"
    _init_project(proj, name="safe-open")
    target = proj / "seeknal" / "models" / "ok.yml"
    target.write_text("kind: source\nname: ok\n", encoding="utf-8")

    # Symlink race during collect() raises symlink_not_allowed
    with patch("seeknal.remote.bundle._open_regular_readonly", side_effect=OSError(errno.ELOOP, "symlink")):
        with pytest.raises(BundleError) as exc_info:
            collect(proj)
    assert exc_info.value.code == "symlink_not_allowed"

    # Non-regular file during collect() raises not_regular_file
    with patch("seeknal.remote.bundle._open_regular_readonly", side_effect=OSError(errno.EINVAL, "not regular")):
        with pytest.raises(BundleError) as exc_info:
            collect(proj)
    assert exc_info.value.code == "not_regular_file"

    # Real call rejects a symlink directly
    link = tmp_path / "link.yml"
    link.symlink_to(target)
    with pytest.raises(OSError):
        _open_regular_readonly(link)


def test_secret_scanner_non_string_and_columns_allowed(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="non-string-cols")
    (proj / "seeknal" / "models" / "schema.yml").write_text(
        "requires_token: true\n"
        "max_token: 512\n"
        "columns:\n"
        "  user_id: int\n"
        "  api_key: string\n"
        "  reset_token: string\n"
        "tables:\n"
        "  - name: t1\n"
        "    columns:\n"
        "      api_key:\n"
        "        type: string\n"
        "        description: external key\n"
        "      bypass: enabled\n",
        encoding="utf-8",
    )
    manifest = build_manifest_for(proj)
    assert any(f["path"] == "seeknal/models/schema.yml" for f in manifest["files"])


@pytest.mark.parametrize(
    "line",
    [
        "password: $PG_PASSWORD",
        "password: ${PG_PASSWORD:}",
        "password: {{env:P}}",
        'password: "{{ env:PG_PASSWORD }}"',
    ],
)
def test_secret_scanner_env_reference_forms_allowed(tmp_path: Path, line: str):
    proj = tmp_path / "proj"
    _init_project(proj, name="env-form-ok")
    (proj / "seeknal" / "models" / "cfg.yml").write_text(line + "\n", encoding="utf-8")
    build_manifest_for(proj)


@pytest.mark.parametrize(
    "line",
    [
        "password: ${PG_PASSWORD:-hunter2}",
        "password: ${PG_PASSWORD:hunter2}",
        "password: hunter2",
        "db_pass: secret123",
        "db_pwd: secret123",
    ],
)
def test_secret_scanner_literal_default_or_pass_pwd_refused(tmp_path: Path, line: str):
    proj = tmp_path / "proj"
    _init_project(proj, name="env-form-bad")
    (proj / "seeknal" / "models" / "cfg.yml").write_text(line + "\n", encoding="utf-8")
    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)
    assert exc_info.value.code == "secret_detected"
    assert "hunter2" not in str(exc_info.value)
    assert "secret123" not in str(exc_info.value)


def test_secret_scanner_nested_credentials_mapping_catches_inner_password(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="nested-creds")
    (proj / "seeknal" / "models" / "cfg.yml").write_text(
        "credentials:\n"
        "  user: alice\n"
        "  password: inner_literal_value\n",
        encoding="utf-8",
    )
    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)
    assert exc_info.value.code == "secret_detected"
    assert exc_info.value.problems[0]["line"] == 3
    assert "inner_literal_value" not in str(exc_info.value)


@pytest.mark.parametrize(
    "yaml_text",
    [
        "pg_url: postgresql://u:hunter2@db/x\n",
        "params:\n  conn: postgresql://u:hunter2@db/x\n",
        "query: \"ATTACH 'postgresql://u:hunter2@db/x'\"\n",
    ],
)
def test_secret_scanner_url_credentials_any_yaml_key_refused(tmp_path: Path, yaml_text: str):
    proj = tmp_path / "proj"
    _init_project(proj, name="any-key-url")
    (proj / "seeknal" / "models" / "cfg.yml").write_text(yaml_text, encoding="utf-8")
    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)
    assert exc_info.value.code == "secret_detected"
    assert "hunter2" not in str(exc_info.value)


def test_secret_scanner_url_placeholders_allowed_yaml_and_python(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="url-placeholders")
    (proj / "seeknal" / "models" / "cfg.yml").write_text(
        "dsn1: postgresql://$PG_USER:$PG_PASSWORD@db/x\n"
        "dsn2: postgresql://${PG_USER:postgres}:${PG_PASSWORD}@db\n"
        "dsn3: postgresql://{{env:U}}:{{env:P}}@db\n"
        'dsn4: "postgresql://{{ env:U }}:{{ env:P }}@db"\n',
        encoding="utf-8",
    )
    (proj / "seeknal" / "models" / "fmt.py").write_text(
        'A = "postgresql://%s:%s@%s/db"\n'
        'B = "postgresql://%(user)s:%(pass)s@%(host)s/db"\n'
        'C = "postgresql://{u}:{p}@{h}/db"\n'
        'D = "postgresql://{}:{}@{}/db"\n',
        encoding="utf-8",
    )
    build_manifest_for(proj)


def test_open_regular_readonly_closes_fd_once(tmp_path: Path):
    import stat as stat_mod
    from unittest.mock import patch
    from seeknal.remote.bundle import _open_regular_readonly

    closed: list[int] = []
    fake_stat = type("S", (), {"st_mode": stat_mod.S_IFIFO | 0o600})()
    with (
        patch("seeknal.remote.bundle.os.open", return_value=42),
        patch("seeknal.remote.bundle.os.fstat", return_value=fake_stat),
        patch("seeknal.remote.bundle.os.close", side_effect=lambda fd: closed.append(fd)),
    ):
        with pytest.raises(OSError):
            _open_regular_readonly(tmp_path / "fifo")

    assert closed == [42]


def test_secret_scanner_yaml_alias_bomb_and_cycles(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="alias-proj")

    (proj / "seeknal" / "models" / "cycle1.yml").write_text("a: &x [*x]\n", encoding="utf-8")
    recs = collect(proj)
    scan(proj, recs)

    (proj / "seeknal" / "models" / "cycle2.yml").write_text("a: &x {b: *x}\n", encoding="utf-8")
    recs = collect(proj)
    scan(proj, recs)

    bomb = """
a: &a ['lol','lol','lol','lol','lol','lol','lol','lol','lol']
b: &b [*a,*a,*a,*a,*a,*a,*a,*a,*a]
c: &c [*b,*b,*b,*b,*b,*b,*b,*b,*b]
d: &d [*c,*c,*c,*c,*c,*c,*c,*c,*c]
e: &e [*d,*d,*d,*d,*d,*d,*d,*d,*d]
f: &f [*e,*e,*e,*e,*e,*e,*e,*e,*e]
"""
    (proj / "seeknal" / "models" / "bomb.yml").write_text(bomb, encoding="utf-8")
    recs = collect(proj)
    t0 = time.perf_counter()
    scan(proj, recs)
    t1 = time.perf_counter()
    assert (t1 - t0) < 1.0, f"Alias bomb scan took too long: {t1 - t0:.2f}s"


def test_secret_scanner_raw_bytes_pem_akia_non_utf8(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="bin-secret-proj")

    raw_content = (
        b"\xff\xfe\x00\x12\n"
        b"some_bytes -----BEGIN RSA PRIVATE KEY----- more_bytes\n"
        b"\x80\x81 " + ("AKIA" + "1234567890" + "ABCDEF").encode("ascii") + b" \x82\n"
    )
    (proj / "seeknal" / "models" / "binary.py").write_bytes(raw_content)

    recs = collect(proj)
    with pytest.raises(BundleError) as exc_info:
        scan(proj, recs)

    err = exc_info.value
    assert err.code == "secret_detected"
    assert len(err.problems) == 2
    assert err.problems[0]["line"] == 2
    assert err.problems[1]["line"] == 3


def test_output_tmp_unsafe_planted_symlink(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="unsafe-proj")

    victim_file = tmp_path / "victim.txt"
    victim_file.write_text("VICTIM ORIGINAL DATA\n", encoding="utf-8")

    bundle_out = tmp_path / "bundle.tar.gz"
    planted_tmp = tmp_path / "bundle.tar.gz.tmp"
    os.symlink(victim_file, planted_tmp)

    with pytest.raises(BundleError) as exc_info:
        write_bundle(proj, bundle_out)

    assert exc_info.value.code == "output_tmp_unsafe"
    assert victim_file.read_text(encoding="utf-8") == "VICTIM ORIGINAL DATA\n"
    assert not bundle_out.exists()


def test_path_validation_errors_and_excluded_areas(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="path-val-proj")

    # Excluded area (docs/) - NOT reported
    docs_dir = proj / "docs"
    docs_dir.mkdir()
    deep_docs = docs_dir
    for i in range(18):
        deep_docs = deep_docs / f"sub{i}"
        deep_docs.mkdir()
    (deep_docs / "doc.txt").write_text("deep doc\n", encoding="utf-8")

    # Allowed area (seeknal/) path_too_deep
    deep_seeknal = proj / "seeknal"
    for i in range(18):
        deep_seeknal = deep_seeknal / f"sub{i}"
        deep_seeknal.mkdir()
    (deep_seeknal / "deep.py").write_text("print('deep')\n", encoding="utf-8")
    deep_rel = "seeknal/" + "/".join(f"sub{i}" for i in range(18)) + "/deep.py"

    # Allowed area path_not_nfc
    nfc_char = "é"
    nfd_char = unicodedata.normalize("NFD", nfc_char)
    (proj / "seeknal" / f"test_{nfd_char}.py").write_text("# non-nfc\n", encoding="utf-8")
    nfc_rel = f"seeknal/test_{nfd_char}.py"

    # Allowed area path_too_long
    long_name = "x" * 250 + ".py"
    (proj / "seeknal" / long_name).write_text("# long\n", encoding="utf-8")
    long_rel = f"seeknal/{long_name}"

    with pytest.raises(BundleError) as exc_info:
        collect(proj)

    expected = [
        (deep_rel, "path_too_deep"),
        (long_rel, "path_too_long"),
        (nfc_rel, "path_not_nfc"),
    ]
    expected.sort(key=lambda x: x[0])
    actual = [(p["path"], p["reason"]) for p in exc_info.value.problems]
    assert actual == expected


def test_limits_file_too_large(tmp_path: Path, capsys):
    proj = tmp_path / "proj"
    _init_project(proj, name="large-proj")

    # Top-level target to verify D25 note is printed even when file_too_large occurs
    (proj / "target").mkdir()
    (proj / "target" / "x.sql").write_text("SELECT 1;\n", encoding="utf-8")

    # 1 MiB + 1 byte
    large_size = 1048576 + 1
    (proj / "seeknal" / "models" / "big.py").write_bytes(b"x" * large_size)
    (proj / "seeknal" / "models" / "a_big.py").write_bytes(b"x" * large_size)

    with pytest.raises(BundleError) as exc_info:
        collect(proj)

    assert exc_info.value.code == "file_too_large"
    assert [p["path"] for p in exc_info.value.problems] == [
        "seeknal/models/a_big.py",
        "seeknal/models/big.py",
    ]
    assert all(p["reason"] == "file_too_large" and "1 MiB" in p.get("hint", "") for p in exc_info.value.problems)
    captured = capsys.readouterr()
    assert "seeknal: pruned 1 local-only tree (target x1)" in captured.err


def test_project_name_invalid(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="Invalid_Project_Name")

    with pytest.raises(BundleError) as exc_info:
        build_manifest_for(proj)

    assert exc_info.value.code == "project_name_invalid"

    # Missing file
    (proj / "seeknal_project.yml").unlink()
    with pytest.raises(BundleError) as exc_info:
        read_project_name(proj)
    assert exc_info.value.code == "project_name_invalid"

    # Symlinked seeknal_project.yml
    target = tmp_path / "real_project.yml"
    target.write_text("name: valid-name\n", encoding="utf-8")
    os.symlink(target, proj / "seeknal_project.yml")
    with pytest.raises(BundleError) as exc_info:
        read_project_name(proj)
    assert exc_info.value.code == "symlink_not_allowed"


def test_bundle_changed_during_scan_and_build(tmp_path: Path, monkeypatch):
    proj = tmp_path / "proj"
    _init_project(proj, name="tamper-proj")

    recs = collect(proj)
    # Modify file after collect before scan
    (proj / "seeknal" / "models" / "users.py").write_text("TAMPERED", encoding="utf-8")
    with pytest.raises(BundleError) as exc_info:
        scan(proj, recs)
    assert exc_info.value.code == "bundle_changed_during_build"

    # Reset file
    (proj / "seeknal" / "models" / "users.py").write_text("print('users')\n", encoding="utf-8")
    out_bundle = tmp_path / "bundle.tar.gz"

    import seeknal.remote.bundle as bundle_mod
    original_build_manifest = bundle_mod.build_manifest_for

    def tampered_build_manifest(root, limits=None):
        m = original_build_manifest(root, limits=limits)
        (proj / "seeknal" / "models" / "users.py").write_text("TAMPERED_AGAIN", encoding="utf-8")
        return m

    monkeypatch.setattr(bundle_mod, "build_manifest_for", tampered_build_manifest)

    with pytest.raises(BundleError) as exc_info:
        write_bundle(proj, out_bundle)

    assert exc_info.value.code == "bundle_changed_during_build"
    assert not out_bundle.exists()
    assert not (tmp_path / "bundle.tar.gz.tmp").exists()


def test_scan_fifo_not_hang(tmp_path: Path):
    proj = tmp_path / "proj"
    _init_project(proj, name="fifo-proj")
    recs = collect(proj)
    target_file = proj / "seeknal" / "models" / "users.py"
    target_file.unlink()
    os.mkfifo(target_file)
    with pytest.raises(BundleError) as exc_info:
        scan(proj, recs)
    assert exc_info.value.code == "bundle_changed_during_build"


@pytest.mark.parametrize(
    "value",
    [
        "x://" + "{}" * 40,
        "https://" + ".".join(f"{{p{i}}}" for i in range(60)) + "/x",
        "x://" + "a" * 200_000,
        "x://$" + "a" * 50_000,
        "a://" * 50_000,
    ],
)
def test_url_credential_check_is_linear(value: str):
    import time
    from seeknal.remote.bundle import _contains_url_credentials

    start = time.perf_counter()
    assert _contains_url_credentials(value) is False
    assert time.perf_counter() - start < 1.0


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("postgresql://u:hunter2@db/x", True),
        ("ATTACH 'postgresql://u:hunter2@db/x'", True),
        ("postgresql://$U:$P@db", False),
        ("postgresql://${PG_USER:postgres}:${PG_PASSWORD}@db", False),
        ("postgresql://{{ env:U }}:{{ env:P }}@db", False),
        ("postgresql://<user>:<password>@host/db", False),
        ("postgresql://{c.user}:{c.pw}@host/db", False),
        ("postgresql://{0!r}:{1:>5}@host/db", False),
        ("postgresql://u:@db", False),
        ("postgresql://u:abc${X}@db", True),
        ("postgresql://u:%sabc@db", True),
        ("${PG_DSN:postgresql://admin:hunter2@db/x}", True),
        ("{{ env:PG_DSN|postgresql://admin:hunter2@db/x }}", True),
        ('{"dsn":"postgresql://admin:hunter2@db/x"}', True),
        ("see <https://admin:hunter2@db/x>", True),
        ("${PG_DSN:postgresql://${U}:${P}@db}", False),
        ("https://user@host", False),
        ("https://host:8080/@me", False),
        ("see https://example.com and mail a@b.com", False),
    ],
)
def test_url_credential_check_cases(value: str, expected: bool):
    from seeknal.remote.bundle import _contains_url_credentials

    assert _contains_url_credentials(value) is expected


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("dbPassword", True),
        ("pgpassword", True),
        ("apikey", True),
        ("client_secret", True),
        ("pass", True),
        ("db_pwd", True),
        ("db_pass", True),
        ("accessToken", True),
        ("secretKey", True),
        ("privatekey", True),
        ("max_tokens", False),
        ("bypass", False),
        ("token_column", False),
    ],
)
def test_secret_key_names(key: str, expected: bool):
    from seeknal.remote.bundle import _is_secret_yaml_key

    assert _is_secret_yaml_key(key) is expected


def test_url_placeholder_defaults_stay_linear():
    import time
    from seeknal.remote.bundle import _contains_url_credentials

    for value in ("x://" + "${a:" * 20_000, "x://" + "{{ env:a|" * 20_000):
        start = time.perf_counter()
        _contains_url_credentials(value)
        assert time.perf_counter() - start < 1.0
