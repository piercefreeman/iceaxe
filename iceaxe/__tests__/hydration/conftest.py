import pytest


@pytest.fixture
def clear_table():
    # Hydration tests decode rows directly, or create their own temp tables, so
    # they skip the shared tables the top-level autouse fixture resets.
    pass
