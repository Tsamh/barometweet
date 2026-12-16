import pytest

from barometweet.config import ConfigError, charger_config


def _ecrire(tmp_path, texte):
    f = tmp_path / "c.yml"
    f.write_text(texte, encoding="utf-8")
    return f


def test_configuration_livree_et_environnement():
    cfg = charger_config(env={"KAFKA_BOOTSTRAP": "kafka:29092", "X_BEARER_TOKEN": " secret "})
    assert cfg.kafka_bootstrap == "kafka:29092" and cfg.sujet == "tweets.bruts" and len(cfg.regles) == 2
    assert cfg.jeton == "secret" and "secret" not in repr(cfg)


@pytest.mark.parametrize("texte", [
    "regles: []", "regles: [{etiquette: A B, requete: x}]", "regles: [{etiquette: a}]", "regles: [",
    "regles: [{etiquette: a, requete: x}, {etiquette: a, requete: y}]"])
def test_regles_refusees(tmp_path, texte):
    with pytest.raises(ConfigError):
        charger_config(_ecrire(tmp_path, texte), env={})
