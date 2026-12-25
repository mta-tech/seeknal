"""Remote-only Python discovery without importing project code."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
import stat
from typing import Any

from seeknal.pipeline.declaration_ast import parse_python_declarations
from seeknal.pipeline.discoverer import hash_python_source

MAX_SOURCE_BYTES = 1024 * 1024


class StaticPythonDiscoverer:
    """Read each bundle source once and preserve its declarations and digest."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root).resolve()
        self._cache: dict[Path, tuple[list[dict[str, Any]], dict[str, list[str]], bytes]] = {}

    def _load(self, path: Path) -> tuple[list[dict[str, Any]], dict[str, list[str]], bytes]:
        path = Path(path)
        if path in self._cache:
            return self._cache[path]
        try:
            relative = path.relative_to(self.root)
        except ValueError as exc:
            raise ValueError("Python source escapes the bundle") from exc
        if not relative.parts or any(part in {"", ".", ".."} for part in relative.parts):
            raise ValueError("Invalid Python source path")
        directory_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
        directory_fd = os.open(self.root, directory_flags)
        try:
            for part in relative.parts[:-1]:
                next_fd = os.open(part, directory_flags, dir_fd=directory_fd)
                os.close(directory_fd)
                directory_fd = next_fd
            fd = os.open(relative.parts[-1], os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0), dir_fd=directory_fd)
            try:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_SOURCE_BYTES:
                    raise ValueError("Python source is not a bounded regular file")
                with os.fdopen(os.dup(fd), "rb") as stream:
                    data = stream.read(MAX_SOURCE_BYTES + 1)
                if len(data) > MAX_SOURCE_BYTES:
                    raise ValueError("Python source exceeds limit")
            finally:
                os.close(fd)
        finally:
            os.close(directory_fd)
        declarations = parse_python_declarations(data, path=relative.as_posix())
        digest = hashlib.sha256(data).hexdigest()
        nodes: list[dict[str, Any]] = []
        deps: dict[str, list[str]] = {}
        for decl in declarations:
            nodes.append({**decl.metadata, "_remote_function_name": decl.function_name,
                          "_remote_source_sha256": digest})
            deps[decl.function_name] = list(decl.dependencies)
        self._cache[path] = (nodes, deps, data)
        return nodes, deps, data

    def parse_file(self, path: Path) -> list[dict[str, Any]]:
        return self._load(path)[0]

    def extract_dependencies_ast(self, path: Path) -> dict[str, list[str]]:
        return self._load(path)[1]

    def code_hash(self, path: Path) -> str:
        """Hash a file's code and PEP 723 header using the bounded bytes already read."""
        return hash_python_source(self._load(path)[2])
