import pytest

from .faux_elastic import FauxElastic


@pytest.fixture
def elastic():
    faux = FauxElastic()
    yield faux
    faux.fermer()


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    from barometweet.flux import session_spark

    s = session_spark("tests", paquets="")  # le connecteur Kafka n'est pas nécessaire : les messages viennent de fichiers
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
