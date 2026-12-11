from sqlalchemy_continuum import make_versioned, versioning_manager  # type: ignore
from sqlalchemy_continuum.plugins import PropertyModTrackerPlugin  # type: ignore
from sqlalchemy_continuum.unit_of_work import UnitOfWork  # type: ignore
from agr_literature_service.api.continuum_plugins import AuditLabelPlugin, CurieLabelPlugin, UserPlugin
from agr_literature_service.global_utils import execute_once


class SavepointSafeUnitOfWork(UnitOfWork):
    """
    Continuum's UnitOfWork, with its version session joining the caller's transaction.

    Continuum writes the version rows through a second Session bound to the caller's
    Connection. With SQLAlchemy 2.0's default join mode, if that Session is created while
    the caller is inside a SAVEPOINT (``with db.begin_nested():``), it opens a SAVEPOINT
    of its own and never releases it. The caller's SAVEPOINT is then no longer the
    Connection's current one, so leaving the ``with`` block warns "nested transaction
    already deassociated from connection" (SCRUM-6882), and SQLAlchemy no longer tracks
    the savepoint the per-item rollback relies on.

    "rollback_only" makes the version session use whatever transaction or SAVEPOINT the
    Connection is in and never commit or roll it back itself; Continuum never commits,
    rolls back or closes that session anyway. The version rows then live and die with
    the caller's SAVEPOINT, like the rows they record.
    """

    _version_session = None

    @property
    def version_session(self):
        return self._version_session

    @version_session.setter
    def version_session(self, session):
        # Set before the session first uses the Connection, which is when the mode is read.
        if session is not None:
            session.join_transaction_mode = "rollback_only"
        self._version_session = session


@execute_once
def enable_versioning():
    user_plugin = UserPlugin()
    versioning_manager.uow_class = SavepointSafeUnitOfWork
    make_versioned(user_cls='UserModel', plugins=[user_plugin, PropertyModTrackerPlugin(), AuditLabelPlugin(),
                                                  CurieLabelPlugin()])
