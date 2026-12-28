"""SQLAlchemy ORM models for the local telemetry spool."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from sqlalchemy import (
    Float,
    ForeignKeyConstraint,
    Index,
    Integer,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from sqlalchemy.types import TypeDecorator

from microcosm_emitter.core.constants import (
    UPLOAD_STATE_PENDING,
)

if TYPE_CHECKING:
    from sqlalchemy.engine import Dialect


class JsonObjectText(TypeDecorator[dict[str, Any]]):
    """Store JSON objects in the spool's existing text-column format."""

    impl = Text
    cache_ok = True

    def process_bind_param(
        self,
        value: dict[str, Any] | None,
        # SQLAlchemy's TypeDecorator calls this override with the dialect; the
        # JSON text is the same for every dialect.
        dialect: Dialect,  # noqa: ARG002
    ) -> str | None:
        """Serialize ``value`` as compact, key-sorted JSON text, or keep ``None``."""
        if value is None:
            return None
        return _serialize_json_object(value)

    def process_result_value(
        self,
        value: str | None,
        # SQLAlchemy's TypeDecorator calls this override with the dialect; the
        # JSON text is decoded the same way for every dialect.
        dialect: Dialect,  # noqa: ARG002
    ) -> dict[str, Any] | None:
        """Decode the stored JSON text, or keep ``None``.

        Raises ``ValueError`` when the text is not JSON or not a JSON object.
        """
        if value is None:
            return None
        decoded = json.loads(value)
        if not isinstance(decoded, dict):
            error_message = "telemetry spool JSON must contain an object"
            # The same type as json.loads's JSONDecodeError for invalid JSON above.
            raise ValueError(error_message)  # noqa: TRY004
        return decoded


def serialized_json_length(value: dict[str, Any]) -> int:
    """Return the stored character count for one mapped JSON object."""
    return len(_serialize_json_object(value))


def _serialize_json_object(value: dict[str, Any]) -> str:
    return json.dumps(
        value,
        separators=(",", ":"),
        sort_keys=True,
        allow_nan=False,
    )


class SpoolModel(DeclarativeBase):
    """Declarative base for the local telemetry spool."""


class TelemetryRunRecord(SpoolModel):
    """One telemetry producer registered for one build run."""

    __tablename__ = "telemetry_runs"

    run_id: Mapped[str] = mapped_column(Text, primary_key=True)
    producer_id: Mapped[str] = mapped_column(Text, primary_key=True)
    registration: Mapped[dict[str, Any]] = mapped_column(
        "registration_json",
        JsonObjectText,
        nullable=False,
    )
    next_sequence: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    upload_state: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default=UPLOAD_STATE_PENDING,
    )
    #: Why a local-only run is excluded from upload or, for a pending run,
    #: why delivery last waited: a given collector token expired or was refused, or
    #: the saved Hugging Face login could not be read.
    local_only_reason: Mapped[str | None] = mapped_column(Text)
    updated_at: Mapped[str] = mapped_column(Text, nullable=False)
    events: Mapped[list[TelemetryEventRecord]] = relationship(
        back_populates="run",
        cascade="all, delete-orphan",
    )


class TelemetryEventRecord(SpoolModel):
    """One ordered telemetry event awaiting collector acknowledgement."""

    __tablename__ = "telemetry_events"
    __table_args__ = (
        UniqueConstraint(
            "run_id",
            "producer_id",
            "sequence",
            name="uq_telemetry_events_run_producer_sequence",
        ),
        ForeignKeyConstraint(
            ["run_id", "producer_id"],
            ["telemetry_runs.run_id", "telemetry_runs.producer_id"],
            name="fk_telemetry_events_run",
        ),
        Index(
            "telemetry_events_run_sequence",
            "run_id",
            "producer_id",
            "sequence",
        ),
    )

    event_id: Mapped[str] = mapped_column(Text, primary_key=True)
    run_id: Mapped[str] = mapped_column(Text, nullable=False)
    producer_id: Mapped[str] = mapped_column(Text, nullable=False)
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(
        "payload_json",
        JsonObjectText,
        nullable=False,
    )
    created_at: Mapped[str] = mapped_column(Text, nullable=False)
    run: Mapped[TelemetryRunRecord] = relationship(back_populates="events")


class GraphPublicationJob(SpoolModel):
    """A graph upload to microcosm-runs that an emitter before 0.20.0 queued.

    Those emitters delivered only ``pending`` jobs. Since 0.20.0 nothing uploads
    them; ``microcosm-emitter resubmit-queued-graphs`` re-submits each to the
    collector and sets ``status`` to ``resubmitted`` or ``not_resubmitted``.
    The table stays at revision ``20261008_02`` so that every emitter release
    on a machine keeps opening the event queue file.
    """

    __tablename__ = "graph_publication_jobs"
    publication_id: Mapped[str] = mapped_column(Text, primary_key=True)
    inventory: Mapped[dict[str, Any]] = mapped_column(JsonObjectText, nullable=False)
    directory: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    next_attempt_at: Mapped[float] = mapped_column(Float, nullable=False)
    lease_until: Mapped[float] = mapped_column(Float, nullable=False)
    receipt: Mapped[dict[str, Any]] = mapped_column(JsonObjectText, nullable=False)
