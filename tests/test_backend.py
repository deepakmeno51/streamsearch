import os

from streamsearch.db import dialect, make_session_factory


def test_suite_runs_on_the_intended_database(tmp_path):
    """Guards TEST_BACKEND=postgres against silently testing SQLite."""
    expected = "postgresql" if os.getenv("TEST_BACKEND") == "postgres" else "sqlite"
    with make_session_factory(f"sqlite:///{tmp_path}/b.db")() as session:
        assert dialect(session) == expected
