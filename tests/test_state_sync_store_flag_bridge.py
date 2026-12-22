"""Regression checks for the pin/archive bridge to state.db (local patch #28).

The agent's ``hermes_state.SessionDB`` facade locked its attribute surface to an
allowlist, so ``set_session_pinned`` / ``set_session_archived`` now raise
``AttributeError``. The bridge must resolve the store interface instead, and
must degrade to "not mirrored" instead of raising when neither surface exists.

Plain asserts only -- this repo's tests are also run without pytest installed.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class _ArchiveChange:
    def __init__(self, changed):
        self.changed = changed


class _StoreSessions:
    """Modern store surface: set_pinned / set_archived."""

    def __init__(self):
        self.calls = []

    def set_pinned(self, session_id, pinned):
        self.calls.append(("pinned", session_id, pinned))
        return True

    def set_archived(self, session_id, archived):
        self.calls.append(("archived", session_id, archived))
        return _ArchiveChange(changed=True)


class _Store:
    def __init__(self):
        self.sessions = _StoreSessions()


class _ModernDb:
    """Facade without the flag setters -- the shape the live agent ships."""

    def __init__(self):
        self._store = _Store()

    def __getattr__(self, name):
        raise AttributeError(name)


class _LegacyDb:
    """Older agent build: facade still carries the setters."""

    def __init__(self):
        self.calls = []

    def set_session_pinned(self, session_id, pinned):
        self.calls.append(("pinned", session_id, pinned))
        return True

    def set_session_archived(self, session_id, archived):
        self.calls.append(("archived", session_id, archived))
        return True


class _EmptyDb:
    def __getattr__(self, name):
        raise AttributeError(name)


class _HandleDb:
    """``_StoreStateDB`` shape (local patch #30): the store handle is ``_handle``, not ``_store``.

    ``_get_state_db`` returns this wrapper when the agent's legacy SessionDB lacks the
    verbs it needs; patch #28 only looked at ``_store`` so the writer resolved to None
    and every archive stayed in the sidecar until the next boot sweep reverted it.
    """

    def __init__(self):
        self._handle = _Store()

    def __getattr__(self, name):
        raise AttributeError(name)


def test_store_state_db_handle_resolves_through_handle():
    db = _HandleDb()
    assert _resolved(db, "pinned")("sid", True) is True
    assert _resolved(db, "archived")("sid", True) is True
    assert db._handle.sessions.calls == [("pinned", "sid", True), ("archived", "sid", True)]


def _resolved(db, attr):
    from api.state_sync import _flag_setter

    setter = _flag_setter(db, attr)
    assert setter is not None, f"no {attr} writer resolved"
    return setter


def test_modern_facade_resolves_through_store():
    db = _ModernDb()
    assert _resolved(db, "pinned")("sid", True) is True
    assert _resolved(db, "archived")("sid", True) is True
    assert db._store.sessions.calls == [("pinned", "sid", True), ("archived", "sid", True)]


def test_legacy_facade_still_works():
    db = _LegacyDb()
    assert _resolved(db, "archived")("sid", False) is True
    assert db.calls == [("archived", "sid", False)]


def test_write_flag_reports_failure_when_no_writer_exists():
    from api.state_sync import _write_flag

    assert _flag_setter_none(_EmptyDb()) is True
    assert _write_flag(_EmptyDb(), "sid", "archived", True) is False


def _flag_setter_none(db):
    from api.state_sync import _flag_setter

    return _flag_setter(db, "archived") is None


def test_archive_path_uses_store_writer():
    """The /api/session/archive mirror must reach the store, not a dead facade."""
    routes = (ROOT / "api" / "routes.py").read_text(encoding="utf-8")
    sync = (ROOT / "api" / "state_sync.py").read_text(encoding="utf-8")
    assert "sync_session_flags(" in routes
    assert "_flag_setter(db, attr)" in sync
    assert "db.set_session_pinned if attr" not in sync
