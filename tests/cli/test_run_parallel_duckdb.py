"""Exercise the parallel CLI in a subprocess so a stuck worker cannot hang pytest."""

import os
from pathlib import Path
import subprocess
import sys

import duckdb


def test_parallel_transforms_read_their_own_results(tmp_path):
    (tmp_path / "seeknal_project.yml").write_text("name: shop\nversion: 1.0.0\n")
    (tmp_path / "orders.csv").write_text("amount\n10\n20\n")
    sources = tmp_path / "seeknal" / "sources"
    sources.mkdir(parents=True)
    (sources / "orders.yml").write_text(
        "kind: source\nname: orders\nsource: csv\ntable: orders.csv\n"
    )
    transforms = tmp_path / "seeknal" / "transforms"
    transforms.mkdir()
    for i in range(3):
        (transforms / f"step{i}.yml").write_text(
            f"kind: transform\nname: step{i}\ninputs:\n  - ref: source.orders\n"
            f"transform: |\n  SELECT amount + {i} AS value FROM source.orders\n"
        )

    env = {k: v for k, v in os.environ.items() if not k.startswith(("ATLAS_", "SEEKNAL_"))}
    env.update(HOME=str(tmp_path), PYTHONPATH=str(Path(__file__).resolve().parents[2] / "src"))
    run = subprocess.run(
        [sys.executable, "-c", "from seeknal.cli.main import main; main()",
         "run", "--parallel", "--max-workers", "3"],
        cwd=tmp_path, env=env, timeout=30, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True,
    )
    assert run.returncode == 0, run.stdout
    with duckdb.connect() as db:
        for i in range(3):
            path = tmp_path / "target" / "intermediate" / f"transform_step{i}.parquet"
            assert db.execute(
                "SELECT value FROM read_parquet(?) ORDER BY value", [str(path)]
            ).fetchall() == [(10 + i,), (20 + i,)]


def _overlap():
    """The second worker must be able to query while the first is in a Python UDF."""
    from threading import Event

    from seeknal.dag.manifest import Manifest, Node, NodeType
    from seeknal.workflow.executors.base import ExecutionContext
    from seeknal.workflow.parallel import ParallelDAGRunner
    from seeknal.workflow.runner import DAGRunner

    entered, finished = Event(), Event()
    connections = []

    def wait_for_peer() -> int:
        entered.set()
        assert finished.wait(30)
        return 1

    class Runner(DAGRunner):
        def _execute_by_type(self, node):
            db = self.exec_context.get_duckdb_connection()
            connections.append(db)
            if node.name == "first":
                db.create_function("wait_for_peer", wait_for_peer, side_effects=True)
                assert db.execute("SELECT wait_for_peer()").fetchone() == (1,)
            elif node.name == "second":
                assert entered.wait(10)
                print("running peer query", flush=True)
                assert db.execute("SELECT 2").fetchone() == (2,)
                finished.set()
            return {}

    manifest = Manifest()
    for name in ("seed", "first", "second", "last"):
        manifest.add_node(Node(id=f"transform.{name}", name=name, node_type=NodeType.TRANSFORM, config={}))
    for name in ("first", "second"):
        manifest.add_edge("transform.seed", f"transform.{name}")
        manifest.add_edge(f"transform.{name}", "transform.last")
    context = ExecutionContext("test", Path.cwd(), Path("target"))
    runner = Runner(manifest, target_path=context.target_path, exec_context=context)
    result = ParallelDAGRunner(runner, max_workers=2).run(set(manifest.nodes))
    assert result.successful_nodes == 4, result.results
    assert context.duckdb_connection is None
    for db in connections:
        try:
            db.execute("SELECT 1")
        except duckdb.ConnectionException:
            continue
        raise AssertionError("worker connection left open")


def test_parallel_workers_can_make_progress_during_a_query(tmp_path):
    env = dict(os.environ, HOME=str(tmp_path), PYTHONPATH=str(Path(__file__).resolve().parents[2] / "src"))
    subprocess.run([sys.executable, str(Path(__file__).resolve())], cwd=tmp_path, env=env,
                   timeout=20, check=True)


if __name__ == "__main__":
    _overlap()
