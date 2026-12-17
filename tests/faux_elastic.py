"""Serveur HTTP minimal qui imite les quelques routes d'Elasticsearch et de Kibana utilisées par le projet."""
import json
import re
import threading
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def _date(x):
    return datetime.fromisoformat(x.replace("Z", "+00:00"))


def _correspond(doc, filtres):
    for f in filtres:
        if "term" in f:
            (champ, valeur), = f["term"].items()
            if doc[champ] != valeur:
                return False
        else:
            (champ, bornes), = f["range"].items()
            ops = {"gte": lambda a, b: a >= b, "lt": lambda a, b: a < b, "lte": lambda a, b: a <= b}
            if not all(ops[o](_date(doc[champ]), _date(v)) for o, v in bornes.items()):
                return False
    return True


class FauxElastic:
    def __init__(self):
        self.index, self.configuration, self.imports, self.refuser = {}, {}, [], False
        faux = self

        class Routes(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def repondre(self, corps, code=200):
                donnees = json.dumps(corps).encode()
                self.send_response(code)
                self.send_header("X-Elastic-Product", "Elasticsearch")
                self.send_header("Content-Type", "application/vnd.elasticsearch+json; compatible-with=8" if "elastic" in
                                 self.headers.get("Accept", "") else "application/json")
                self.send_header("Content-Length", str(len(donnees)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(donnees)

            def traiter(self):
                brut = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                chemin = self.path.split("?")[0]
                if chemin == "/_bulk":
                    self.repondre(faux.bulk([json.loads(l) for l in brut.splitlines() if l.strip()]))
                elif chemin.endswith("/_search"):
                    demande = json.loads(brut)
                    docs = faux.index.get(chemin.split("/")[1], {}).values()
                    trouves = [d for d in docs if _correspond(d, demande["query"]["bool"]["filter"])][:demande["size"]]
                    self.repondre({"hits": {"hits": [{"_source": d} for d in trouves]}})
                elif chemin == "/api/saved_objects/_import":
                    lignes = re.search(rb"\r\n\r\n(.*)\r\n--", brut, re.S).group(1).splitlines()
                    faux.imports.append([json.loads(l) for l in lignes])
                    self.repondre({"success": True, "successCount": len(lignes)})
                elif self.command == "HEAD":
                    self.repondre({}, 200 if chemin[1:] in faux.index else 404)
                elif chemin.startswith(("/_ilm", "/_index_template")):
                    faux.configuration[chemin] = json.loads(brut)
                    self.repondre({"acknowledged": True})
                else:
                    faux.index.setdefault(chemin[1:], {})
                    self.repondre({"acknowledged": True})

            do_GET = do_POST = do_PUT = do_HEAD = traiter

        self.serveur = ThreadingHTTPServer(("127.0.0.1", 0), Routes)
        self.adresse = f"http://127.0.0.1:{self.serveur.server_port}"
        threading.Thread(target=self.serveur.serve_forever, daemon=True).start()

    def bulk(self, lignes):
        items = []
        for action, doc in zip(lignes[::2], lignes[1::2]):
            cible = action["index"]
            if self.refuser:
                items.append({"index": {"_id": cible["_id"], "status": 400, "error": {"type": "mapper_parsing_exception"}}})
            else:
                self.index.setdefault(cible["_index"], {})[cible["_id"]] = doc
                items.append({"index": {"_id": cible["_id"], "status": 201}})
        return {"errors": self.refuser, "items": items}

    def fermer(self):
        self.serveur.shutdown()
        self.serveur.server_close()
