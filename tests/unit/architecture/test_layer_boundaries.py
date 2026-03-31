import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
TARGET_DIRS = [
    ROOT / "app" / "domain",
    ROOT / "app" / "application",
]
BANNED_PREFIXES = ("fastapi", "sqlalchemy", "faststream", "httpx")


def _imports_for(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def test_domain_and_application_layers_do_not_import_frameworks() -> None:
    violations: dict[str, list[str]] = {}

    for target_dir in TARGET_DIRS:
        for path in sorted(target_dir.rglob("*.py")):
            banned = sorted(
                imported
                for imported in _imports_for(path)
                if imported.startswith(BANNED_PREFIXES)
            )
            if banned:
                violations[str(path.relative_to(ROOT))] = banned

    assert violations == {}
