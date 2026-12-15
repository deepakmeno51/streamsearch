import json
from pathlib import Path


class Checkpoints:
    """Tiny JSON file so a failed or interrupted run resumes where the last successful batch ended."""

    def __init__(self, path: str = ".checkpoints.json"):
        self.path = Path(path)
        self.data = json.loads(self.path.read_text()) if self.path.exists() else {}

    def get(self, key: str) -> str | None:
        return self.data.get(key)

    def set(self, key: str, value: str) -> None:
        self.data[key] = value
        self.path.write_text(json.dumps(self.data, indent=2))
