import pytest

from retail_lakehouse import session


@pytest.fixture(scope="session")
def spark():
    spark = session.get_spark()
    yield spark
    spark.stop()


@pytest.fixture(scope="module")
def new_lake(spark, tmp_path_factory):
    """Start an empty lakehouse in its own folder and return the paths of its files."""
    def create():
        root = tmp_path_factory.mktemp("lake")
        for layer in session.LAYERS:
            spark.sql(f"DROP SCHEMA IF EXISTS {layer} CASCADE")
        session.open_local(spark, root)
        return str(root / "landing"), str(root / "checkpoints")
    return create
