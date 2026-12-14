"""Host explicitly selected modules with independent periodic workers."""

import json
import socket
import threading
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from microcosm_emitter.host.constants import (
    ACK_ERROR,
    ACK_OK,
    DELIMITER,
    DRAIN_SECONDS,
    MAX_MESSAGE_BYTES,
    MAX_PENDING_REQUESTS,
    READ_BYTES,
    SOCKET_TIMEOUT,
    TICK_SECONDS,
)
from microcosm_emitter.host.contracts import JsonObject, ServiceModule
from microcosm_emitter.host.errors import LocalServiceError, ModuleUnavailableError
from microcosm_emitter.host.request_dispatch import (
    ModuleRequest,
    ModuleRequestDispatcher,
)


def _read_request(connection: socket.socket) -> Mapping[str, Any]:
    data = bytearray()
    while DELIMITER not in data:
        chunk = connection.recv(min(READ_BYTES, MAX_MESSAGE_BYTES + 1 - len(data)))
        if not chunk:
            error_message = "incomplete request"
            raise ValueError(error_message)
        data.extend(chunk)
        if len(data) > MAX_MESSAGE_BYTES:
            error_message = "request too large"
            raise ValueError(error_message)
    request = json.loads(bytes(data).split(DELIMITER, 1)[0])
    if not isinstance(request, Mapping):
        error_message = "request must be an object"
        raise TypeError(error_message)
    return request


def _send_reply(connection: socket.socket, response: bytes) -> None:
    """Send ``response`` and close the connection; a send that fails is dropped."""
    try:
        connection.sendall(response)
    except OSError:
        pass
    finally:
        connection.close()


def _encode_reply(value: object, too_large_message: str) -> bytes:
    response = json.dumps(value, allow_nan=False).encode() + DELIMITER
    if len(response) > MAX_MESSAGE_BYTES:
        raise ValueError(too_large_message)
    return response


class ServiceRuntime:
    """Serve the selected modules on a Unix socket until stopped.

    Each module gets a thread that calls its ``tick`` every ``tick_seconds``, and
    a serial worker for its requests. The host stops on a ``close`` request, when
    ``is_parent_alive`` returns false, or when every module's thread has failed.
    """

    # The host's entry point and many tests build the runtime with these
    # settings, passed by name, so the signature stays as they call it.
    def __init__(  # noqa: PLR0913
        self,
        socket_path: Path,
        module: ServiceModule | None = None,
        *,
        modules: Mapping[str, ServiceModule] | None = None,
        is_parent_alive: Callable[[], bool],
        tick_seconds: float = TICK_SECONDS,
        drain_seconds: float = DRAIN_SECONDS,
        description: Mapping[str, Any] | None = None,
    ) -> None:
        """Hold the socket path, the modules and the timing settings.

        Pass either one ``module``, served as ``default``, or a non-empty
        ``modules`` mapping; anything else raises ``ValueError``. ``description``
        is the answer to a ``hello`` request.
        """
        self.socket_path = socket_path
        # Finalize the module lists before accepting any hello requests.
        self.description = None if description is None else dict(description)
        if (module is None) == (modules is None):
            error_message = "Select one module or an explicit module mapping."
            raise ValueError(error_message)
        self.modules = dict(modules) if modules is not None else {"default": module}
        if not self.modules:
            error_message = "At least one module is required."
            raise ValueError(error_message)
        self.module = module
        self.is_parent_alive = is_parent_alive
        self.tick_seconds = tick_seconds
        self.drain_seconds = drain_seconds
        self._stop = threading.Event()
        self._worker_error: Exception | None = None
        self._failed: set[str] = set()
        self._requests: ModuleRequestDispatcher | None = None
        self._parent_exited = False
        self._shutdown_deadline: float | None = None

    def stop(self) -> None:
        """Make ``run`` stop accepting connections and shut the modules down."""
        self._stop.set()

    def run(self, *, skip_unavailable: bool = False) -> None:
        """Initialize the modules, serve the socket until stopped, then close them.

        With ``skip_unavailable``, a module that raises ``ModuleUnavailableError``
        during initialization is skipped if another module can serve.
        Shutdown gives the modules ``drain_seconds`` to finish accepted requests
        and close, then removes the socket file. Raises ``LocalServiceError``
        when a module's thread failed or shutdown timed out.
        """
        workers: dict[str, threading.Thread] = {}
        initialized: list[ServiceModule] = []
        bound = False
        try:
            self._initialize_modules(initialized, skip_unavailable=skip_unavailable)
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
                # The launcher owns a fresh private directory. Never unlink an
                # existing socket which might belong to another running host.
                server.bind(str(self.socket_path))
                bound = True
                self.socket_path.chmod(0o600)
                server.listen(16)
                server.settimeout(SOCKET_TIMEOUT)
                self._start_workers(workers)
                self._serve(server)
        finally:
            self._shut_down(workers, initialized, bound=bound)
        if self._worker_error is not None:
            error_message = (
                f"Service worker failed ({type(self._worker_error).__name__})."
            )
            raise LocalServiceError(error_message) from self._worker_error

    def _initialize_modules(
        self, initialized: list[ServiceModule], *, skip_unavailable: bool
    ) -> None:
        """Close skipped modules here and leave all other cleanup to shutdown."""
        for name, module in list(self.modules.items()):
            initialized.append(module)
            try:
                module.initialize()
            except ModuleUnavailableError:
                if not skip_unavailable or len(self.modules) == 1:
                    raise
                initialized.pop()
                del self.modules[name]
                module.close(time.monotonic())
                if self.description is not None:
                    self.description["modules"] = sorted(self.modules)
                    self.description["skipped_modules"] = sorted(
                        [*self.description["skipped_modules"], name]
                    )

    def _start_workers(self, workers: dict[str, threading.Thread]) -> None:
        """Start the request dispatcher, then each module's thread, into ``workers``."""
        self._requests = ModuleRequestDispatcher(
            self.modules, max_pending_requests=MAX_PENDING_REQUESTS
        )
        self._requests.start()
        for name, module in self.modules.items():
            worker = threading.Thread(
                target=self._work, args=(name, module), daemon=True
            )
            worker.start()
            workers[name] = worker

    def _serve(self, server: socket.socket) -> None:
        """Answer connections until stopped or until the parent process exits."""
        while not self._stop.is_set():
            if not self.is_parent_alive():
                self._parent_exited = True
                return
            try:
                connection, _ = server.accept()
            except TimeoutError:
                continue
            connection.settimeout(SOCKET_TIMEOUT)
            response = self._respond(connection)
            if response is not None:
                _send_reply(connection, response)

    def _shut_down(
        self,
        workers: Mapping[str, threading.Thread],
        initialized: list[ServiceModule],
        *,
        bound: bool,
    ) -> None:
        """Stop the threads, close the modules that have none, remove the socket file.

        A module with a thread closes itself when that thread ends. The socket
        file is removed only when ``run`` bound it.
        """
        deadline = time.monotonic() + self.drain_seconds
        join_deadline = deadline + SOCKET_TIMEOUT
        self._shutdown_deadline = deadline
        self.stop()
        if self._requests is not None:
            self._requests.stop()
        for worker in workers.values():
            worker.join(timeout=max(0, join_deadline - time.monotonic()))
            if worker.is_alive():
                self._worker_error = TimeoutError("Service shutdown timed out.")
        for name, module in self.modules.items():
            if module in initialized and name not in workers:
                if self._requests is None or self._requests.wait(
                    name, timeout=max(0, join_deadline - time.monotonic())
                ):
                    module.close(deadline)
                else:
                    self._worker_error = TimeoutError("Service shutdown timed out.")
        if bound:
            self.socket_path.unlink(missing_ok=True)

    def _respond(self, connection: socket.socket) -> bytes | None:
        try:
            return self._answer(connection)
        # Any failure rejects only this request; the host keeps serving.
        except Exception:  # noqa: BLE001
            # Module errors reject this request, never acknowledge lost data.
            return ACK_ERROR

    def _answer(self, connection: socket.socket) -> bytes | None:
        request = _read_request(connection)
        action = request.get("action")
        if action in {"message", "query"}:
            message = request.get("message")
            if not isinstance(message, Mapping):
                error_message = "message must be an object"
                raise ValueError(error_message)
            name = request.get("module")
            if name is None and len(self.modules) == 1:
                name = next(iter(self.modules))
            if name not in self.modules or name in self._failed:
                error_message = "module is unavailable"
                raise ValueError(error_message)
            if self._requests is None:
                error_message = "Requests start before socket intake."
                raise AssertionError(error_message)
            if not self._requests.submit(
                name,
                ModuleRequest(
                    connection,
                    lambda: self._handle_request(name, action, message),
                ),
            ):
                error_message = "module request queue is unavailable"
                raise ValueError(error_message)
            return None  # The module worker now owns this connection.
        if action == "hello" and self.description is not None:
            return _encode_reply(self.description, "description too large")
        if action == "close":
            self.stop()
        elif action != "ping":
            error_message = "unsupported action"
            raise ValueError(error_message)
        return ACK_OK

    def _handle_request(self, name: str, action: str, message: JsonObject) -> bytes:
        try:
            return self._run_request(name, action, message)
        # Any failure rejects only this request; the host keeps serving.
        except Exception:  # noqa: BLE001
            return ACK_ERROR

    def _run_request(self, name: str, action: str, message: JsonObject) -> bytes:
        if name in self._failed:
            error_message = "module is unavailable"
            raise ValueError(error_message)
        module = self.modules[name]
        if action == "query":
            handler = getattr(module, "query", None)
            if not callable(handler):
                error_message = "module does not support queries"
                raise ValueError(error_message)
            return _encode_reply(handler(message), "response too large")
        module.handle_message(message)
        return ACK_OK

    def _started_requests(self) -> ModuleRequestDispatcher:
        """Return the request dispatcher, which ``run`` starts before any worker."""
        if self._requests is None:
            error_message = "Requests start before workers."
            raise AssertionError(error_message)
        return self._requests

    def _work(self, name: str, module: ServiceModule) -> None:
        try:
            while not self._stop.wait(self.tick_seconds):
                module.tick(time.monotonic())
        # A failing module is marked failed and its error kept for run to raise
        # at shutdown; the other modules keep running.
        except Exception as error:  # noqa: BLE001
            self._worker_error = error
            self._failed.add(name)
            if len(self._failed) == len(self.modules):
                self.stop()
        finally:
            try:
                # Periodic uploads stay independent of request work, but lifecycle
                # callbacks must never close resources still in use by a request.
                requests = self._started_requests()
                if self._stop.is_set():
                    requests.stop()
                    requests.wait_all()
                else:
                    requests.stop_module(name)
                    requests.wait(name)
                if self._parent_exited and name not in self._failed:
                    module.parent_exited()
                module.close(
                    self._shutdown_deadline
                    if self._shutdown_deadline is not None
                    else time.monotonic() + self.drain_seconds
                )
            # A failure while shutting the module down is kept the same way, for
            # run to raise at shutdown.
            except Exception as error:  # noqa: BLE001
                self._worker_error = error
                self._failed.add(name)
                if len(self._failed) == len(self.modules):
                    self.stop()
