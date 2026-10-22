"""Local notification artwork: available without an external image host."""
from functools import lru_cache
from pathlib import Path


@lru_cache(maxsize=1)
def default_poster_bytes() -> bytes:
    path = Path(__file__).resolve().parent.parent / 'runtime/assets/branding/logo-fallback-1024.png'
    try:
        data = path.read_bytes()
        return data if data.startswith(b'\x89PNG\r\n\x1a\n') and len(data) <= 5 * 1024 * 1024 else b''
    except OSError:
        return b''
