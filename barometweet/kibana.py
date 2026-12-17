"""Tableau de bord Kibana décrit en code : graphiques Vega-Lite et objets prêts à importer.

Les graphiques suivent la période choisie dans Kibana, et le tableau de bord se rafraîchit toutes les 10 secondes.
"""
from __future__ import annotations

import json

import requests

from .depot import ALERTES, FENETRES, TWEETS

SCHEMA = "https://vega.github.io/schema/vega-lite/v5.json"
TONS = {"negatifs": ("négatif", "#ec4647"), "neutres": ("neutre", "#c2c2c2"), "positifs": ("positif", "#257de0")}
COULEURS_SUJETS = ["#257de0", "#f47230", "#00b894", "#f2a600"]
GRILLE = {"view": {"stroke": None}, "axis": {"gridColor": "#e7e7e7", "domainColor": "#c2c2c2", "labelColor": "#666666",
                                             "titleColor": "#666666", "tickColor": "#c2c2c2"},
          "legend": {"labelColor": "#666666", "titleColor": "#666666", "orient": "top"}}


def _source(index: str, champ_date: str, corps: dict, chemin: str = "hits.hits") -> dict:
    """Requête limitée à la période et aux filtres du tableau de bord."""
    return {"url": {"%context%": True, "%timefield%": champ_date, "index": index, "body": corps}, "format": {"property": chemin}}


def _derniers(champ_date: str, taille: int) -> dict:
    return {"size": taille, "sort": [{champ_date: "desc"}]}


def _temps(**options) -> dict:
    return {"field": "_source.debut", "type": "temporal", "axis": {"title": None, "grid": False, "format": "%d/%m %H:%M", "labelOverlap": True},
            **options}


def _graphique(**spec) -> dict:
    return {"$schema": SCHEMA, "config": GRILLE, **spec}


def volume_par_ton() -> dict:
    libelle = "{" + ", ".join(f"'_source.{c}': '{n}'" for c, (n, _) in TONS.items()) + "}[datum.champ]"
    return _graphique(
        data=_source(FENETRES, "debut", _derniers("debut", 5000)),
        transform=[{"fold": [f"_source.{c}" for c in TONS], "as": ["champ", "tweets"]}, {"calculate": libelle, "as": "ton"},
                   {"calculate": "indexof(['négatif', 'neutre', 'positif'], datum.ton)", "as": "rang"}],
        mark={"type": "bar", "tooltip": True},
        encoding={
            "x": _temps(timeUnit="yearmonthdatehoursminutes"),
            "y": {"field": "tweets", "type": "quantitative", "aggregate": "sum", "title": "tweets par minute"},
            "color": {"field": "ton", "type": "nominal", "title": None,
                      "scale": {"domain": [n for n, _ in TONS.values()], "range": [c for _, c in TONS.values()]}},
            "order": {"field": "rang", "type": "quantitative", "sort": "ascending"}})


def score_par_sujet() -> dict:
    return _graphique(
        data=_source(FENETRES, "debut", _derniers("debut", 5000)),
        mark={"type": "line", "strokeWidth": 2, "point": True, "tooltip": True},
        encoding={
            "x": _temps(),
            "y": {"field": "_source.score_moyen", "type": "quantitative", "title": "score moyen", "scale": {"domain": [-1, 1]}},
            "color": {"field": "_source.sujet", "type": "nominal", "title": None, "scale": {"range": COULEURS_SUJETS}}})


def hashtags() -> dict:
    corps = {"size": 0, "aggs": {"tags": {"terms": {"field": "hashtags", "size": 10}}}}
    return _graphique(
        data=_source(f"{TWEETS}-*", "cree_le", corps, "aggregations.tags.buckets"),
        mark={"type": "bar", "color": "#257de0", "cornerRadiusEnd": 4, "height": {"band": 0.6}, "tooltip": True},
        encoding={"y": {"field": "key", "type": "nominal", "sort": "-x", "axis": {"title": None}},
                  "x": {"field": "doc_count", "type": "quantitative", "title": "tweets"}})


def _liste(donnees: dict, champ_date: str, texte: str, taille: int) -> dict:
    """Liste de textes, du plus récent au plus ancien."""
    return _graphique(
        data=donnees,
        transform=[{"calculate": f"utcFormat(toDate(datum._source.{champ_date}), '%H:%M') + '   ' + {texte}", "as": "ligne"},
                   {"window": [{"op": "row_number", "as": "rang"}], "sort": [{"field": f"_source.{champ_date}", "order": "descending"}]}],
        mark={"type": "text", "align": "left", "x": 5, "limit": 900, "color": "#191919", "fontSize": 12},
        encoding={"y": {"field": "rang", "type": "ordinal", "axis": None, "scale": {"domain": list(range(1, taille + 1))}},
                  "text": {"field": "ligne", "type": "nominal"}})


def liste_alertes() -> dict:
    texte = ("datum._source.sujet + ' : ' + datum._source.negatifs + ' tweets négatifs (' + "
             "format(datum._source.part_negative, '.0%') + '), habituellement ' + datum._source.habituel")
    return _liste(_source(ALERTES, "debut", _derniers("debut", 10)), "debut", texte, 10)


def derniers_negatifs() -> dict:
    corps = {**_derniers("cree_le", 12), "query": {"bool": {"must": [
        "%dashboard_context-must_clause%", {"term": {"ton": "negatif"}}, {"range": {"cree_le": {"%timefilter%": True}}}],
        "filter": ["%dashboard_context-filter_clause%"], "must_not": ["%dashboard_context-must_not_clause%"]}}}
    # %context% et une requête explicite s'excluent : les filtres du tableau de bord sont insérés dans la requête
    donnees = {"url": {"index": f"{TWEETS}-*", "body": corps}, "format": {"property": "hits.hits"}}
    return _liste(donnees, "cree_le", "join(datum._source.sujets, ', ') + ' : ' + datum._source.texte", 12)


# (titre, graphique, x, y, largeur, hauteur) sur la grille de 48 colonnes de Kibana
PANNEAUX = [
    ("Tweets par minute et par ton", volume_par_ton, 0, 0, 28, 14),
    ("Alertes (heure UTC)", liste_alertes, 28, 0, 20, 14),
    ("Score moyen par marque", score_par_sujet, 0, 14, 28, 14),
    ("Hashtags les plus cités", hashtags, 28, 14, 20, 14),
    ("Derniers tweets négatifs (heure UTC)", derniers_negatifs, 0, 28, 48, 14),
]


def objets() -> list[dict]:
    """Objets sauvegardés de Kibana : vues de données pour l'exploration, puis tableau de bord."""
    vues = [{"type": "index-pattern", "id": nom, "references": [],
             "attributes": {"title": motif, "name": nom, "timeFieldName": date}}
            for nom, motif, date in ((TWEETS, f"{TWEETS}-*", "cree_le"), (FENETRES, FENETRES, "debut"), (ALERTES, ALERTES, "debut"))]
    panneaux = [{
        "type": "visualization", "panelIndex": str(i), "gridData": {"x": x, "y": y, "w": l, "h": h, "i": str(i)},
        "embeddableConfig": {"enhancements": {}, "savedVis": {
            "title": titre, "description": "", "type": "vega", "uiState": {}, "data": {"aggs": [], "searchSource": {}},
            "params": {"spec": json.dumps(graphique(), ensure_ascii=False, indent=2)}}},
    } for i, (titre, graphique, x, y, l, h) in enumerate(PANNEAUX, 1)]
    tableau = {"type": "dashboard", "id": "barometweet", "references": [], "attributes": {
        "title": "barometweet", "description": "Ton des tweets par marque, en direct",
        "panelsJSON": json.dumps(panneaux, ensure_ascii=False),
        "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
        "timeRestore": True, "timeFrom": "now-30m", "timeTo": "now", "refreshInterval": {"pause": False, "value": 10_000},
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}}}
    return [*vues, tableau]


def importer(adresse: str) -> int:
    """Importe les objets par l'API de Kibana, en remplaçant la version précédente ; renvoie leur nombre."""
    contenu = "\n".join(json.dumps(o, ensure_ascii=False) for o in objets())
    rep = requests.post(f"{adresse.rstrip('/')}/api/saved_objects/_import", params={"overwrite": "true"}, headers={"kbn-xsrf": "true"},
                        files={"file": ("barometweet.ndjson", contenu.encode("utf-8"), "application/ndjson")}, timeout=60)
    rep.raise_for_status()
    corps = rep.json()
    if not corps.get("success"):
        raise RuntimeError(f"import refusé par Kibana : {corps.get('errors')}")
    return corps["successCount"]
