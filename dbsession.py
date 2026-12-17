import logging
import os

from sqlalchemy import create_engine, text
from sqlalchemy.orm import declarative_base, sessionmaker, Session as _Session

_logger = logging.getLogger(__name__)

engine = create_engine(os.getenv("SQL_URI"), echo=False, pool_size=60, max_overflow=120, pool_pre_ping=True)
Base = declarative_base()


class SafeSession(_Session):
    """
    Session subclass that ensures a rollback is attempted on exception
    and always closes the connection when exiting a context. This prevents
    returning connections in an aborted transaction state to the pool.
    """
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        # If an exception occurred, try to rollback to clear the transaction
        if exc_type is not None:
            try:
                self.rollback()
            except Exception:
                pass
        # Always close the session to return connection to the pool
        try:
            self.close()
        except Exception:
            pass
        # Do not suppress exceptions
        return False

# Use SafeSession as the session class for sessionmaker
session_maker = sessionmaker(bind=engine, class_=SafeSession, expire_on_commit=False)


# The same number as in htn-rest-server, so the two programs also wait for each other.
_CREATE_ALL_LOCK_KEY = 4282004200


def create_all(drop=False):
    with engine.begin() as conn:
        # create_all first asks which tables exist and then creates the missing ones. Another
        # program doing the same on an empty database at the same moment (the REST server, or
        # a second filler such as a balance-only instance) makes one of the two fail. The
        # advisory lock is held until this transaction ends, so they go one after another.
        conn.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _CREATE_ALL_LOCK_KEY})
        if drop:
            Base.metadata.drop_all(conn)
        Base.metadata.create_all(conn)
