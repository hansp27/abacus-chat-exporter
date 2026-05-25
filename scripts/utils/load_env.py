"""Load KEY=VALUE pairs from a .env file into os.environ."""

import os
import pathlib


def find_project_root(start: pathlib.Path | None = None) -> pathlib.Path:
    """Return the nearest directory containing .env or .env.example."""
    current = (start or pathlib.Path.cwd()).resolve()
    for candidate in [current, *current.parents]:
        if (candidate / ".env").is_file() or (candidate / ".env.example").is_file():
            return candidate
    return current


def load_dotenv(
    path: pathlib.Path | None = None,
    *,
    override: bool = False,
) -> pathlib.Path | None:
    """
    Load environment variables from a .env file.

    Existing environment variables are kept unless override=True.
    Returns the path loaded, or None if no .env file was found.
    """
    if path is None:
        path = find_project_root() / ".env"
    else:
        path = path.resolve()

    if not path.is_file():
        return None

    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        if not sep:
            continue
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if not override and key in os.environ:
            continue
        os.environ[key] = value

    return path
