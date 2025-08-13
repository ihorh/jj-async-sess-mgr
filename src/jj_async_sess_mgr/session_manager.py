"""TODO DatabaseSessionManager."""

import functools
from asyncio import current_task
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from typing import Any, Self

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_scoped_session,
    async_sessionmaker,
    create_async_engine,
)

_ERR_DB_NI = RuntimeError("DB Session Manager is not initialized")
_MSG_SESSION_EXPECTED = """
----------------
Db session not available in the context of current task.

In FastAPI context, use dependency: Depends(db_provider.scoped)
Outside of FastAPI, use decorator:  db_provider.dbconnect
----------------"""
_ERR_SESSION_EXPECTED = RuntimeError(_MSG_SESSION_EXPECTED)
_MSG_SESSION_NOT_EXPECTED = """
----------------
dbconnect decorator expects no active session in current task

Make sure to not mix FastAPI dependency Depends(db_provider.scoped)
with db_provider.dbconnect decorator.
----------------"""
_ERR_SESSION_NOT_EXPECTED = RuntimeError(_MSG_SESSION_NOT_EXPECTED)


class _AsyncSessionMakerNI(async_sessionmaker[AsyncSession]):
    pass


_ASYNC_SESSIONMAKER_NI = _AsyncSessionMakerNI()


class _AsyncScopedSessionNI(async_scoped_session[AsyncSession]):
    def __init__(self) -> None:
        super().__init__(_ASYNC_SESSIONMAKER_NI, scopefunc=current_task)

    def __call__(self, **_kw: Any) -> AsyncSession:
        raise _ERR_DB_NI


_ASYNC_SCOPED_SESSION_NI = _AsyncScopedSessionNI()


class DatabaseSessionManager:
    _session_manager: Self | None = None

    def __init__(self, *, database_url: str) -> None:
        self._database_url = database_url
        self._engine: AsyncEngine | None = None
        self._session_maker = _ASYNC_SESSIONMAKER_NI
        self._session = _ASYNC_SCOPED_SESSION_NI

    @property
    def engine(self) -> AsyncEngine:
        if not self._engine:
            raise _ERR_DB_NI
        return self._engine

    def has_session(self) -> bool:
        return self._session.registry.has()

    def session(self) -> AsyncSession:
        return self._session()

    def session_registered(self) -> AsyncSession:
        if not self.has_session():
            raise _ERR_SESSION_EXPECTED
        return self._session.registry()

    async def session_remove(self) -> None:
        await self._session.remove()

    async def init_db(self) -> None:
        self._engine = create_async_engine(
            self._database_url,
            pool_size=100,
            max_overflow=0,
            pool_recycle=3600,
            pool_pre_ping=False,
        )

        self._session_maker = async_sessionmaker(autocommit=False, autoflush=False, bind=self._engine)

        self._session = async_scoped_session(self._session_maker, scopefunc=current_task)

        # assign class-static variable for decorator to work
        DatabaseSessionManager._session_manager = self

    async def close(self) -> None:
        DatabaseSessionManager._session_manager = None

        if self._engine:
            await self._engine.dispose()
            self._engine = None
        self._session_maker = _ASYNC_SESSIONMAKER_NI
        self._session = _ASYNC_SCOPED_SESSION_NI


class DatabaseSessionProvider:
    """Useful utility class to created scoped async session and access current session instance anywhere.

    Normally, have one instance of this class in the application.
    """

    def __init__(self, sessionmanager: DatabaseSessionManager) -> None:
        self._sessionmanager = sessionmanager

    async def scoped(self) -> AsyncIterator[AsyncSession]:
        """Return async scoped session generator suitable for use with FastAPI's Depends().

        When inside scope which has session initialized by call of this
        method, call current() on instance of DatabaseSessionProvider to
        accesss this session.

        Make sure to call session.commit() at least at the end of the scope.
        """
        session = self._sessionmanager.session()
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await self._sessionmanager.session_remove()

    async def current(self) -> AsyncSession:
        """Get async db session from current scope if it is initialized by .scoped() method.

        :raises:
            RuntimeException: if there is no session in the current scope.
        """
        return self._sessionmanager.session_registered()



def dbconnect[**Param, R](func: Callable[Param, Awaitable[R]]) -> Callable[Param, Coroutine[Any, Any, R]]:
    """Decorate function which should have access to db session.

    # TODO: needs better doc
    """

    @functools.wraps(func)
    async def wrapper(*args: Param.args, **kwargs: Param.kwargs) -> R:
        sessionmanager = DatabaseSessionManager._session_manager  # noqa: SLF001
        if not sessionmanager:
            raise _ERR_DB_NI
        if sessionmanager.has_session():
            raise _ERR_SESSION_NOT_EXPECTED

        session = sessionmanager.session()
        try:
            result = await func(*args, **kwargs)
            await session.commit()
            return result
        except:
            await session.rollback()
            raise
        finally:
            await sessionmanager.session_remove()

    return wrapper
