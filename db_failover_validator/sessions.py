"""Connection-scoped tenant session variables and prepared statements."""

from __future__ import annotations

from .bounded import BoundedRegistry
from .errors import CapacityExceeded, ProtocolError
from .model import ConnectionLease, PreparedStatement, ResourceLimits, SessionState


class SessionManager:
    def __init__(self, limits: ResourceLimits):
        self.limits = limits
        self.sessions = BoundedRegistry(
            "connection_sessions",
            limits.max_connections_per_pool * 2,
            limits.session_bytes,
        )
        self.statements = BoundedRegistry(
            "prepared_statements",
            limits.max_prepared_statements,
            limits.statement_bytes,
        )
        self.variable_rejections = 0

    def create_session(self, lease: ConnectionLease, at_ms: int) -> SessionState:
        session = SessionState(
            connection_token=lease.token,
            tenant_id=lease.tenant_id,
            created_at_ms=at_ms,
        )
        self.sessions.add(lease.token, session)
        return session

    def get_session(self, connection_token: str) -> SessionState:
        session = self.sessions.get(connection_token)
        if session is None:
            raise ProtocolError("SESSION_MISSING", f"no session for {connection_token}")
        return session

    def set_variable(self, session: SessionState, name: str, value: str) -> None:
        encoded_size = len(name.encode()) + len(str(value).encode())
        if name not in session.variables and len(session.variables) >= self.limits.max_session_variables:
            self.variable_rejections += 1
            raise CapacityExceeded(
                "session_variables", "entries",
                self.limits.max_session_variables, len(session.variables) + 1,
            )
        current_bytes = sum(len(key.encode()) + len(val.encode()) for key, val in session.variables.items())
        if name not in session.variables and current_bytes + encoded_size > self.limits.max_variable_bytes:
            self.variable_rejections += 1
            raise CapacityExceeded(
                "session_variables", "bytes",
                self.limits.max_variable_bytes, current_bytes + encoded_size,
            )
        session.variables[name] = str(value)

    def prepare(
        self,
        session: SessionState,
        lease: ConnectionLease,
        handle: str,
        name: str,
        sql: str,
        at_ms: int,
        parameter_count: int = 0,
    ) -> PreparedStatement:
        key = f"ps:{lease.token}:{handle}"
        existing = self.statements.get(key)
        if isinstance(existing, PreparedStatement):
            session.statement_handles[handle] = key
            return existing
        statement = PreparedStatement(
            key=key,
            handle=handle,
            name=name,
            sql=sql,
            tenant_id=session.tenant_id,
            connection_token=lease.token,
            slot_id=lease.slot_id,
            epoch=lease.epoch,
            created_at_ms=at_ms,
            parameter_count=parameter_count,
        )
        self.statements.add(key, statement)
        session.statement_handles[handle] = key
        return statement

    def resolve(self, session: SessionState, handle: str) -> PreparedStatement:
        key = session.statement_handles.get(handle)
        if key is None:
            raise ProtocolError(
                "PREPARED_STATEMENT_NOT_FOUND",
                f"handle {handle!r} is not registered on connection {session.connection_token}",
                {"handle": handle, "connection_token": session.connection_token},
            )
        statement = self.statements.require(key)
        if statement.connection_token != session.connection_token:
            raise ProtocolError(
                "PREPARED_STATEMENT_CROSS_CONNECTION",
                "prepared statement belongs to another connection incarnation",
                {"handle": handle, "owner": statement.connection_token, "current": session.connection_token},
            )
        return statement

    def resolve_foreign_handle(self, handle: str) -> PreparedStatement:
        """Resolve a wire handle without trusting the caller's tenant cache."""
        for statement in self.statements.values():
            if statement.handle == handle:
                return statement
        raise ProtocolError("PREPARED_STATEMENT_UNKNOWN", f"unknown prepared handle {handle!r}")

    def close_session(self, connection_token: str) -> None:
        session = self.sessions.remove(connection_token)
        if session is None:
            return
        for key in list(session.statement_handles.values()):
            self.statements.remove(key)

    def snapshot(self) -> dict:
        return {
            "sessions": self.sessions.snapshot(),
            "prepared_statements": self.statements.snapshot(),
            "variable_rejections": self.variable_rejections,
        }
