"""Project-only disk storage for Ask context, memory and plans."""

from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from pydantic_ai import ModelRetry
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.workspaces import LocalWorkspaceBackend, Workspace
from pydantic_ai_backends import ConfinedWorkspace, WorkspacePathError

from .tools._security import BLOCKED_FILES


class _ProjectFiles(ConfinedWorkspace):
    async def check(self, path: str) -> None:
        await super().check(path)
        target = await self.realpath(await self.resolve(path))
        if Path(path).name.lower() in BLOCKED_FILES or Path(target).name.lower() in BLOCKED_FILES:
            raise WorkspacePathError("Access to sensitive project file blocked")


@dataclass
class ProjectWorkspace(AbstractCapability):
    working_dir: Path

    def get_workspace(self, ctx, *, ref):
        # Never select a different host directory from session history.
        return _ProjectFiles(Workspace(LocalWorkspaceBackend(self.working_dir)))

    async def before_tool_execute(self, ctx, *, call, tool_def, args):
        # Local import tools accept files outside the project by design
        # (e.g. ~/Downloads/sales.xlsx), but never a sensitive config file.
        key = {
            "read_tabular": "path_or_url",
            "write_ingested_table": "source_path",
            "check_ingestion_drift": "source_path",
            "profile_data": "file_path",
            "extract_from_image": "image_path",
        }.get(call.tool_name)
        value = args.get(key) if key else None
        if value and urlparse(value).scheme not in {"http", "https"}:
            path = self.working_dir / Path(value).expanduser()
            if path.name.lower() in BLOCKED_FILES or path.resolve().name.lower() in BLOCKED_FILES:
                raise ModelRetry("Access denied: sensitive configuration file")
        return args

