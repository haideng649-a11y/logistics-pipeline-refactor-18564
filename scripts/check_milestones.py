#!/usr/bin/env python3
"""Verify 5-node Milestone DAG acyclicity, Mermaid diagram, checkpoint registry, and M1..M5 execution."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections import deque
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
EXPECTED_NODES = {"M1", "M2", "M3", "M4", "M5"}


def verify_milestones(milestones_dir: Path, *, execute_against_reference: bool = False) -> dict[str, Any]:
    dag_file = milestones_dir / "dag.json"
    mmd_file = milestones_dir / "dag.mmd"
    ckpt_file = milestones_dir / "checkpoints.json"

    for req in (dag_file, mmd_file, ckpt_file):
        if not req.is_file():
            raise ValueError(f"Missing mandatory milestone file: {req.name}")

    dag = json.loads(dag_file.read_text(encoding="utf-8"))
    ckpts = json.loads(ckpt_file.read_text(encoding="utf-8")).get("checkpoints", {})
    mmd_text = mmd_file.read_text(encoding="utf-8")

    nodes = dag.get("nodes", [])
    edges = dag.get("edges", [])
    node_ids = {str(n["id"]) for n in nodes}
    if node_ids != EXPECTED_NODES:
        raise ValueError(f"DAG node mismatch: expected {sorted(EXPECTED_NODES)}, got {sorted(node_ids)}")

    if set(ckpts.keys()) != EXPECTED_NODES:
        missing = sorted(EXPECTED_NODES - set(ckpts.keys()))
        raise ValueError(f"checkpoints.json missing milestone definitions: {missing}")

    if len(edges) < 5:
        raise ValueError(f"DAG must define at least 5 dependency edges, found {len(edges)}")

    adj: dict[str, list[str]] = {nid: [] for nid in node_ids}
    indeg: dict[str, int] = {nid: 0 for nid in node_ids}
    for edge in edges:
        src = str(edge["from"])
        dst = str(edge["to"])
        if src not in node_ids or dst not in node_ids:
            raise ValueError(f"Edge references unknown node: {src} -> {dst}")
        if f"{src} --> {dst}" not in mmd_text:
            raise ValueError(f"Mermaid dag.mmd missing edge '{src} --> {dst}'")
        adj[src].append(dst)
        indeg[dst] += 1

    # Kahn topological sort to ensure strict acyclicity
    q = deque(sorted(nid for nid, deg in indeg.items() if deg == 0))
    topo_order: list[str] = []
    while q:
        cur = q.popleft()
        topo_order.append(cur)
        for nxt in sorted(adj[cur]):
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                q.append(nxt)

    if len(topo_order) != len(node_ids):
        raise ValueError("Cycle detected in milestone DAG!")

    # Syntax-check all 5 checkpoint shell scripts
    for nid in sorted(EXPECTED_NODES):
        rel_script = ckpts[nid]["script"]
        script_path = (REPO_ROOT / rel_script) if not (milestones_dir / Path(rel_script).name).is_file() else (milestones_dir / Path(rel_script).name)
        if not script_path.is_file():
            raise ValueError(f"Checkpoint script missing for {nid}: {rel_script}")
        chk = subprocess.run(["bash", "-n", str(script_path)], capture_output=True, text=True, timeout=10)
        if chk.returncode != 0:
            raise ValueError(f"Shell syntax error in {script_path.name}: {chk.stderr}")

    executed: list[str] = []
    if execute_against_reference:
        with tempfile.TemporaryDirectory(prefix="ms_ref_") as tmp:
            ws_copy = Path(tmp) / "workspace"
            shutil.copytree(REPO_ROOT / "workspace", ws_copy)
            env = dict(os.environ)
            env["HARBOR_WORKSPACE_DIR"] = str(ws_copy)
            env["DATABASE_URL"] = f"sqlite:///{Path(tmp) / 'ms.sqlite3'}"
            env["REDIS_URL"] = f"sqlite:///{Path(tmp) / 'ms_streams.sqlite3'}"
            solve_res = subprocess.run(
                ["bash", str(REPO_ROOT / "solution" / "solve.sh")],
                cwd=str(REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
            )
            if solve_res.returncode != 0:
                raise RuntimeError(f"Failed applying reference solution for milestone check:\n{solve_res.stderr}")

            for nid in topo_order:
                script_path = REPO_ROOT / ckpts[nid]["script"]
                run_res = subprocess.run(
                    ["bash", str(script_path)],
                    cwd=str(REPO_ROOT),
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=120,
                )
                if run_res.returncode != 0 or f"MILESTONE_{nid}_PASSED=1" not in run_res.stdout:
                    raise RuntimeError(f"Milestone {nid} failed execution:\n{run_res.stdout}\n{run_res.stderr}")
                executed.append(nid)

    return {
        "status": "PASS",
        "nodes_count": len(node_ids),
        "edges_count": len(edges),
        "topological_order": topo_order,
        "executed_against_reference": executed,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate Milestone DAG and check_m1..m5.sh scripts")
    parser.add_argument("--milestones-dir", type=Path, default=REPO_ROOT / "milestones")
    parser.add_argument("--execute-against-reference", action="store_true")
    args = parser.parse_args()

    try:
        res = verify_milestones(args.milestones_dir, execute_against_reference=args.execute_against_reference)
    except Exception as exc:
        print(f"MILESTONE_CHECK_FAILED: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(res, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
