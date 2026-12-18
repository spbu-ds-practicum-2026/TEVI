from __future__ import annotations
import os, tempfile

def next_generation(path: str) -> int:
    try:
        with open(path, encoding="utf-8") as fh:
            value = fh.read().strip()
            if not value.isascii() or not value.isdecimal():
                raise ValueError("ожидалось неотрицательное целое число")
            cur = int(value)
    except FileNotFoundError:
        cur = 0
    except (ValueError, OSError) as exc:
        raise RuntimeError(f"не восстановить поколение: {exc}") from exc
    nxt = cur + 1
    d = os.path.dirname(path) or "."
    os.makedirs(d, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=d, prefix=".gen-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(str(nxt)); fh.flush(); os.fsync(fh.fileno())
        os.replace(tmp, path)
        dfd = os.open(d, os.O_DIRECTORY); os.fsync(dfd); os.close(dfd)
    except OSError as exc:
        raise RuntimeError(f"не сохранить поколение: {exc}") from exc
    return nxt
