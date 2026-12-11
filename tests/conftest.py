import os
import sys

import pytest
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Force les workers et le driver Spark à utiliser le même interpréteur Python
# que celui qui exécute les tests (celui du venv). Sans cela, le worker lance
# le `python3` du PATH système, ce qui provoque PYTHON_VERSION_MISMATCH si la
# version système diffère de celle du venv.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark():
    """
    Crée une session Spark locale pour les tests, configurée pour Delta Lake.
    
    Cette fixture utilise la méthode recommandée par le package `delta-spark`
    pour configurer la session Spark. `configure_spark_with_delta_pip`
    s'assure que la bonne version des JARs Delta, déjà installée localement
    par pip, est utilisée. C'est plus robuste que de dépendre du téléchargement
    via `spark.jars.packages`.
    
    La configuration inclut également `spark.driver.host` pour la stabilité
    des tests sur macOS.
    """
    builder = SparkSession.builder \
        .appName("skifer-tests") \
        .master("local[2]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

    # Utilise la fonction helper de delta-spark pour injecter la configuration du JAR
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    yield spark
    spark.stop()


def pytest_configure(config):
    surface = os.environ.get("SKIFER_LIVE_QUALIFICATION")
    if surface:
        config.pluginmanager.register(_LiveQualification(surface))


class _LiveQualification:
    def __init__(self, surface):
        self.surface = surface
        self.passed_calls = set()
        self.qualified = False

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_makereport(self, item, call):
        outcome = yield
        report = outcome.get_result()
        if not any(mark.args == (self.surface,) for mark in item.iter_markers("live")):
            return
        if report.when == "call" and report.passed and not hasattr(report, "wasxfail"):
            self.passed_calls.add(item.nodeid)
        if report.when == "teardown" and item.nodeid in self.passed_calls:
            self.qualified |= report.passed
            self.passed_calls.discard(item.nodeid)

    def pytest_sessionfinish(self, session, exitstatus):
        if not self.qualified:
            reporter = session.config.pluginmanager.get_plugin("terminalreporter")
            if reporter:
                reporter.write_line("")
                reporter.write_line(f"Live qualification did not execute: {self.surface}")
            session.exitstatus = pytest.ExitCode.TESTS_FAILED


@pytest.fixture
def block_module(monkeypatch):
    from importlib.abc import MetaPathFinder

    def block(module):
        class BlockedModule(MetaPathFinder):
            def find_spec(self, fullname, path, target=None):
                if fullname == module:
                    raise ModuleNotFoundError(f"No module named '{fullname}'", name=fullname)

        monkeypatch.delitem(sys.modules, module, raising=False)
        monkeypatch.setattr(sys, "meta_path", [BlockedModule(), *sys.meta_path])

    return block
