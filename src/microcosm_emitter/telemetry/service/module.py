"""Telemetry lifecycle and delivery, independent of the local socket host."""

import math
import threading
import time

from microcosm_emitter.core.auth import shared_session
from microcosm_emitter.core.collector_origin import (
    COLLECTOR_ORIGIN_SETTING,
    DEVELOPMENT_COLLECTOR_URL_SETTING,
    configured_collector_origin,
)
from microcosm_emitter.core.constants import (
    DEFAULT_HEARTBEAT_SECONDS,
    DRAIN_RETRY_SECONDS,
    FAILURE_CLASS_UNEXPECTED_PROCESS_EXIT,
    MINIMUM_HEARTBEAT_SECONDS,
)
from microcosm_emitter.host.contracts import JsonObject, ModuleContext
from microcosm_emitter.telemetry.protocol import UNEXPECTED_PROCESS_EXIT_MESSAGE
from microcosm_emitter.telemetry.requests import COMMAND_FAIL
from microcosm_emitter.telemetry.service.clocks import SleepDetector, SystemClocks
from microcosm_emitter.telemetry.service.collector import CollectorDelivery
from microcosm_emitter.telemetry.service.environment import machine_environment
from microcosm_emitter.telemetry.service.lifecycle import (
    LifecycleState,
    heartbeat_event,
    process_request,
    started_event,
)
from microcosm_emitter.telemetry.service.readings import (
    MachineReader,
    reading_details,
)
from microcosm_emitter.telemetry.service.resources import ProcessTreeSampler
from microcosm_emitter.telemetry.service.spool import EventSpool


class TelemetryModule:
    """Persist before acknowledging; authenticate and deliver on the worker thread."""

    def __init__(self, configuration: JsonObject, context: ModuleContext) -> None:
        """Hold the configuration and context; ``initialize`` opens the event queue."""
        self.configuration = configuration
        self.context = context
        self.spool: EventSpool | None = None
        self.delivery: CollectorDelivery | None = None
        self._lock = threading.RLock()
        self.lifecycle = LifecycleState()
        self.clocks = SystemClocks()
        self.sleep_detector = SleepDetector()

    def initialize(self) -> None:
        """Read the settings, open the event queue and record that the run started.

        An untrusted collector origin or an unusable given collector token is
        refused before the event queue is opened, and a heartbeat interval that
        is not finite raises ``ValueError``. The run is registered and its
        started event appended, with a resource sample and the description of
        the machine.
        """
        self.registration = dict(self.configuration["registration"])
        heartbeat = float(
            self.configuration.get("heartbeat_seconds", DEFAULT_HEARTBEAT_SECONDS)
        )
        if not math.isfinite(heartbeat):
            error_message = "heartbeat interval must be finite"
            raise ValueError(error_message)
        self.heartbeat_seconds = max(MINIMUM_HEARTBEAT_SECONDS, heartbeat)
        self._last_reading_at = time.monotonic()
        self._next_heartbeat = self._last_reading_at + self.heartbeat_seconds
        self.sampler = ProcessTreeSampler(self.context.parent_pid)
        self.machine = MachineReader(self.context.parent_pid)
        # Refuse an untrusted origin, or an unusable given collector token,
        # before opening the spool.
        session = shared_session(
            self.context.services, configured_collector_origin(self.configuration)
        )
        self.spool = EventSpool(self.configuration["spool_path"])
        try:
            self.delivery = CollectorDelivery(
                self.spool,
                self.registration,
                session=session,
                # Empty settings count as unset, as configured_collector_origin
                # treats them, so the delivery and the session agree.
                development_collector_url=(
                    self.configuration.get(DEVELOPMENT_COLLECTOR_URL_SETTING) or None
                ),
                collector_origin=(
                    self.configuration.get(COLLECTOR_ORIGIN_SETTING) or None
                ),
            )
            self.spool.register(self.registration)
            self.spool.append(
                self.registration,
                started_event(
                    self.configuration.get("identity", {}), machine_environment()
                ),
                resources=self.sampler.sample(),
            )
        except Exception:
            self.spool.close()
            raise

    def handle_message(self, message: JsonObject) -> None:
        """Turn one build request into events and append them to the event queue.

        The lifecycle state changes only once the events are stored.
        """
        with self._lock:
            state, events = process_request(self.lifecycle, message, self.clocks.read())
            if events:
                self.spool.append_many(
                    self.registration, events, resources=self.sampler.sample()
                )
            # Never advance stage state if a transaction fails.
            self.lifecycle = state

    def tick(self, now: float) -> None:
        """Do the periodic work: a heartbeat, pruning and delivery.

        Delivery sends this run's events. Before that, unless the run has finished,
        it may send a batch that another build left in the queue, when
        ``CollectorDelivery.flush_another_run`` allows one. Shutdown waits
        for the tick in progress, and this order means that nothing follows this
        run's own upload in it.

        ``now`` is a ``time.monotonic()`` reading, which stops while the
        machine sleeps. Each tick samples the build's processes and checks the
        clocks for a sleep. A heartbeat, with a reading, is appended when it is
        due, or at once after a sleep with the sleep too, while the run has not
        finished; the next one is then due a full interval later. Pruning runs
        only when it is due.
        """
        with self._lock:
            resources = self.sampler.sample()
            sleep = self.sleep_detector.observe(self.clocks.read())
            due = now >= self._next_heartbeat
            if not self.lifecycle.finished and (due or sleep is not None):
                interval = max(0.0, now - self._last_reading_at)
                reading = reading_details(
                    self.lifecycle,
                    interval_seconds=interval,
                    late_seconds=max(0.0, now - self._next_heartbeat),
                    process_tree=self.sampler.tree_reading(interval),
                    machine=self.machine.reading(),
                )
                self.spool.append(
                    self.registration,
                    heartbeat_event(
                        self.lifecycle,
                        reading,
                        None if sleep is None else sleep.as_details(),
                    ),
                    resources=resources,
                )
                self._last_reading_at = now
                self._next_heartbeat = now + self.heartbeat_seconds
        # Network I/O must never hold the lock used by local message handling.
        self.spool.prune_if_due()
        if not self.lifecycle.finished:
            self.delivery.flush_another_run()
        self.delivery.flush_own_run()

    def parent_exited(self) -> None:
        """Fail an unfinished run because the build process exited unexpectedly."""
        with self._lock:
            if not self.lifecycle.finished:
                self.handle_message(
                    {
                        "command": COMMAND_FAIL,
                        "message": UNEXPECTED_PROCESS_EXIT_MESSAGE,
                        "failure_class": FAILURE_CLASS_UNEXPECTED_PROCESS_EXIT,
                        "failed_during": self.lifecycle.last_stage,
                    }
                )

    def close(self, deadline: float) -> None:
        """Deliver this run's events until ``deadline``, then close the event queue.

        ``deadline`` is a ``time.monotonic()`` value. Delivery stops earlier when
        none of this run's events are left to deliver or when this emitter cannot
        deliver them. No other build's events are sent from here.
        """
        try:
            if self.delivery is not None:
                while time.monotonic() < deadline and self.spool.has_deliverable(
                    str(self.registration["run_id"]),
                    str(self.registration["producer_id"]),
                ):
                    if not self.delivery.flush_own_run():
                        if self.delivery.waiting_for_credential:
                            # Nothing more can be delivered from here.
                            break
                        time.sleep(
                            min(
                                DRAIN_RETRY_SECONDS, max(0, deadline - time.monotonic())
                            )
                        )
        finally:
            if self.spool is not None:
                self.spool.close()
