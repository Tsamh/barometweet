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


def test_reglages_du_traitement(tmp_path):
    cfg = charger_config(_ecrire(tmp_path, "regles: [{etiquette: a, requete: x}]\nalertes: {negatifs_min: 3, part_negative: 0.4}\n"),
                         env={"SENTIMENT_MODELE": "lexique", "ALERTES_WEBHOOK": "https://secret"})
    assert cfg.modele == "lexique" and cfg.seuils.negatifs_min == 3 and cfg.seuils.historique == 30
    assert "secret" not in repr(cfg)


@pytest.mark.parametrize("texte", ["alertes: {seuil: 1}", "alertes: {part_negative: 40}", "alertes: {negatifs_min: 0}", "alertes: {silence: 1.5}",
                                   "alertes: {historique: 3}", "stockage: {retention_jours: zero}", "traitement: {tweets_par_lot: 0}"])
def test_reglages_refuses(tmp_path, texte):
    with pytest.raises(ConfigError):
        charger_config(_ecrire(tmp_path, f"regles: [{{etiquette: a, requete: x}}]\n{texte}\n"), env={})
