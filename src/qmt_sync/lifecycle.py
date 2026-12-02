"""Deterministic multi-resource close and partial-init cleanup helpers."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from typing import Protocol


class Closable(Protocol):
    def close(self) -> None: ...


def close_resources(resources: Iterable[Closable]) -> None:
    """Attempt to close every unique resource and re-raise the first error."""
    seen: set[int] = set()
    first_error: Exception | None = None
    for resource in resources:
        if id(resource) in seen:
            continue
        seen.add(id(resource))
        try:
            resource.close()
        except Exception as exc:
            if first_error is None:
                first_error = exc
    if first_error is not None:
        raise first_error


@contextmanager
def close_on_error(resources: Iterable[Closable]) -> Iterator[None]:
    """Close acquired resources if body raises, preserving the original error."""
    try:
        yield
    except BaseException as exc:
        try:
            close_resources(resources)
        except Exception as close_exc:
            exc.add_note(f"cleanup failed while handling error: {close_exc!r}")
        raise
