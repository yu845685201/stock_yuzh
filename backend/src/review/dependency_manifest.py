"""Conservative complete source closure and recoverable runtime identity."""

import importlib.metadata
import platform
from pathlib import Path
from .input_evidence import content_hash, EvidenceStore


def dependency_manifest(root, store, mode="quant"):
    root = Path(root)
    files = {}
    # Include all backend sources: a conservative superset catches dynamic imports.
    for base in (root / "backend/src", root / "skills/stock-analysis-chain"):
        for p in sorted(base.rglob("*")):
            if p.is_file() and p.suffix in {".py", ".md", ".yaml", ".yml", ".html", ".css"}:
                if mode == "quant" and p.name in {"digest.py", "check_digest.py"}:
                    continue
                if "__pycache__" not in p.parts:
                    files[str(p.relative_to(root))] = store.put(p.read_text(encoding="utf-8"))
    taxonomy = root / "config/concept_tag_taxonomy.yaml"
    if taxonomy.exists():
        files[str(taxonomy.relative_to(root))] = store.put(taxonomy.read_text())
    req = root / "backend/requirements.txt"
    if req.exists():
        files[str(req.relative_to(root))] = store.put(req.read_text())
    environment = {
        "python": platform.python_version(),
        "packages": dict(
            sorted(
                (d.metadata["Name"], d.version)
                for d in importlib.metadata.distributions()
                if d.metadata["Name"]
            )
        ),
    }
    return {
        "files": files,
        "code_hash": content_hash({path: ref["content_hash"] for path, ref in files.items()}),
        "environment": environment,
        "environment_hash": content_hash(environment),
    }


def verify_dependencies(manifest):
    for ref in manifest["files"].values():
        EvidenceStore.get(ref)
