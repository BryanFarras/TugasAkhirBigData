"""Pecah file SQL bertanda ``-- name:`` menjadi kamus nama -> query."""
from pathlib import Path

ANALYTICS = Path(__file__).resolve().parents[1] / "storage/schema/analytics.sql"


def load_queries(path: Path = ANALYTICS) -> dict[str, str]:
    queries = {}
    for block in path.read_text().split("-- name:")[1:]:
        name, body = block.split("\n", 1)
        lines = [line for line in body.splitlines() if not line.lstrip().startswith("--")]
        queries[name.strip()] = "\n".join(lines).split(";")[0].strip()
    return queries
