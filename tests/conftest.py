"""TEST_BACKEND=postgres reruns the whole suite on PostgreSQL: every sqlite URL a test asks for becomes its own database.
Uses TEST_PG_ADMIN_URL if set (for example a CI service container), otherwise an embedded server from `pgserver`."""
import hashlib
import os
import sys

import pytest

if os.getenv("TEST_BACKEND") == "postgres":

    @pytest.fixture(scope="session", autouse=True)
    def postgres_backend():
        import psycopg

        import streamsearch.db as db

        admin = os.getenv("TEST_PG_ADMIN_URL")
        server = None
        if not admin:
            import tempfile

            import pgserver

            server = pgserver.get_server(tempfile.mkdtemp(prefix="ss_pg_"))
            admin = server.get_uri()
        original = db.make_session_factory

        def make(url: str):
            if url.startswith("sqlite"):
                name = "t_" + hashlib.md5(url.encode()).hexdigest()[:16]
                with psycopg.connect(admin, autocommit=True) as conn:
                    if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone():
                        conn.execute(f'CREATE DATABASE "{name}"')
                base, sep, query = admin.partition("?")
                url = base.rsplit("/", 1)[0] + f"/{name}" + (sep + query if sep else "")
            return original(url)

        patched = []
        for module in list(sys.modules.values()):
            if getattr(module, "make_session_factory", None) is original:
                module.make_session_factory = make
                patched.append(module)
        yield
        for module in patched:
            module.make_session_factory = original
        if server is not None:
            server.cleanup()
