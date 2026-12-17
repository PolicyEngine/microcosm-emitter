"""Coordinate producers sharing one telemetry queue.

The kernel releases a producer's flock on exit, even after SIGKILL. A
service that can take the same lock may deliver the abandoned run. Every
emitter release sharing a spool must keep the same directory, digest and lock
type.
"""

from __future__ import annotations

import os
import time
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING

from microcosm_emitter.host.errors import ModuleUnavailableError
from microcosm_emitter.telemetry.constants import (
    LEASE_DIRECTORY_SUFFIX,
    LEASE_FILE_SUFFIX,
    LEASE_RETRY_SECONDS,
    MAX_LEASE_OPEN_ATTEMPTS,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from types import TracebackType
    from typing import Self

try:
    import fcntl
except ImportError:
    fcntl = None


class OwnLeaseUnavailableError(ModuleUnavailableError):
    """A service could not take its own producer's lease."""


class ProducerLease:
    """An exclusive lock held until release or process exit."""

    def __init__(self, path: Path, descriptor: int) -> None:
        """Take ownership of the locked descriptor."""
        self.path = path
        self._descriptor: int | None = descriptor

    @property
    def held(self) -> bool:
        """Return whether this lease still holds its lock."""
        return self._descriptor is not None

    def release(self, *, remove: bool = False) -> None:
        """Optionally unlink the file while still locked, then close it."""
        if self._descriptor is None:
            return
        descriptor, self._descriptor = self._descriptor, None
        try:
            if remove:
                self.path.unlink(missing_ok=True)
        finally:
            os.close(descriptor)

    def __enter__(self) -> Self:
        """Hold the lease for the duration of a delivery attempt."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Release the lease even if the attempt failed."""
        self.release()


class ProducerLeases:
    """The lease files of every producer sharing one spool."""

    def __init__(self, directory: Path | str) -> None:
        """Remember the directory without creating it."""
        self.directory = Path(directory)

    @classmethod
    def beside(cls, spool_path: Path | str) -> ProducerLeases:
        """Locate the lease directory beside the spool."""
        spool = Path(spool_path)
        return cls(spool.with_name(spool.name + LEASE_DIRECTORY_SUFFIX))

    @property
    def supported(self) -> bool:
        """Return whether the platform offers advisory file locks."""
        return fcntl is not None

    def path(self, run_id: str, producer_id: str) -> Path:
        """Name a lease without putting either identifier in the path."""
        digest = sha256(f"{run_id}\0{producer_id}".encode()).hexdigest()
        return self.directory / f"{digest}{LEASE_FILE_SUFFIX}"

    def exists(self, run_id: str, producer_id: str) -> bool:
        """Return whether a producer has a lease file, held or free."""
        return self.path(run_id, producer_id).exists()

    def try_acquire(
        self, run_id: str, producer_id: str, *, create: bool
    ) -> ProducerLease | None:
        """Try once, returning None for a busy lock.

        Without creation, FileNotFoundError identifies a producer that
        might predate leases. Other OS errors cannot establish liveness.
        """
        if create:
            self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        return _lock(self.path(run_id, producer_id), create=create)

    def hold(
        self,
        run_id: str,
        producer_id: str,
        *,
        timeout_seconds: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> ProducerLease | None:
        """Wait out brief contention or OS errors when starting a producer."""
        if not self.supported:
            return None
        deadline = clock() + timeout_seconds
        while True:
            try:
                lease = self.try_acquire(run_id, producer_id, create=True)
            except OSError:
                lease = None
            remaining = deadline - clock()
            if lease is not None or remaining <= 0:
                return lease
            sleep(min(LEASE_RETRY_SECONDS, remaining))

    def sweep(self, keep: Iterable[tuple[str, str]]) -> int:
        """Remove free leases, preserving pending runs for immediate adoption."""
        if not self.supported:
            return 0
        kept = {self.path(*run) for run in keep}
        removed = 0
        for path in self.directory.glob(f"*{LEASE_FILE_SUFFIX}"):
            if path in kept:
                continue
            try:
                lease = _lock(path, create=False)
                if lease is not None:
                    lease.release(remove=True)
                    removed += 1
            except OSError:
                continue
        return removed


def _lock(path: Path, *, create: bool) -> ProducerLease | None:
    """Lock the file still named by the path, retrying a race with a sweep."""
    if fcntl is None:
        message = "Advisory file locks are unavailable."
        raise OSError(message)
    flags = os.O_RDWR | (os.O_CREAT if create else 0)
    for _ in range(MAX_LEASE_OPEN_ATTEMPTS):
        descriptor = os.open(path, flags, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if _names_open_file(path, descriptor):
                return ProducerLease(path, descriptor)
        except BlockingIOError:
            os.close(descriptor)
            return None
        except BaseException:
            os.close(descriptor)
            raise
        # A sweeper unlinked the file between open and flock. Reopen it
        # so the next attempt locks the same inode as any new producer.
        os.close(descriptor)
    return None


def _names_open_file(path: Path, descriptor: int) -> bool:
    try:
        return os.path.samestat(path.stat(), os.fstat(descriptor))
    except FileNotFoundError:
        return False
