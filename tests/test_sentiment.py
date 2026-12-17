import pytest

from barometweet import demo
from barometweet.sentiment import AnalyseurLexique, AnalyseurTransformers, charger, preparer


def test_preparation_comme_a_l_entrainement():
    assert preparer("@Wave_SN voir https://t.co/abc, merci a@b.sn") == "@user voir http merci a@b.sn"
    assert preparer(None) == ""


def test_lexique_sur_les_textes_de_demonstration():
    for ton, textes in demo.TEXTES.items():
        assert [t for t, _ in AnalyseurLexique().analyser([x.format(m="Jokko Pay") for x in textes])] == [ton] * len(textes)


def test_lexique_partage():
    assert AnalyseurLexique().analyser(["Bravo, mais trop lent", "super super nul"]) == [("neutre", 0.0), ("positif", 0.3333)]


def test_transformers_lit_les_probabilites():
    recus = []

    def classifieur(textes, batch_size):
        recus.extend(textes)
        return [[{"label": "Negative", "score": 0.7}, {"label": "neutral", "score": 0.2}, {"label": "positive", "score": 0.1}]] * len(textes)

    analyseur = AnalyseurTransformers("x", classifieur=classifieur)
    assert analyseur.analyser(["@a nul", "b"]) == [("negatif", -0.6)] * 2 and recus == ["@user nul", "b"]
    assert analyseur.analyser([]) == []


def test_modele_incompatible():
    with pytest.raises(ValueError, match="étiquettes"):
        AnalyseurTransformers("x", classifieur=lambda t, batch_size: [[{"label": "5 stars", "score": 1}]]).analyser(["a"])


def test_un_seul_chargement():
    assert charger("lexique") is charger("lexique")
