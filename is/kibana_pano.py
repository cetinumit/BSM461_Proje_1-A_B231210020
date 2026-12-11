# -*- coding: utf-8 -*-
"""Z9 — Kibana panosunu API ile kurar (elle tıklamadan, yeniden üretilebilir).

  docker compose --profile arama --profile pano up -d
  docker compose exec araclar python is/kibana_pano.py
  → http://localhost:5601/app/dashboards#/view/bsm461-pano

Üç veri görünümü (web-loglari, akis-5xx, akis-yavas-yol) ve üç Lens görseli:
  1. Zamana göre istek sayısı, durum sınıfına göre yığılmış (2xx/3xx/4xx/5xx)
  2. Yol kalıbı başına 5xx sayısı (en çok 10) — Toplu 2 sorusu
  3. Akış: pencere başına 5xx oranı ve eşik çizgisi — Akış 1 sorusu
"""
import json, sys, urllib.request

KIBANA = "http://kibana:5601"
H = {"kbn-xsrf": "true", "Content-Type": "application/json"}


def istek(yontem, yol, govde=None):
    r = urllib.request.Request(KIBANA + yol, method=yontem, headers=H,
                               data=json.dumps(govde).encode("utf-8") if govde is not None else None)
    with urllib.request.urlopen(r, timeout=60) as y:
        return json.loads(y.read() or b"{}")


GORUNUMLER = {"dv-web-loglari": ("web-loglari", "olay_zamani"),
              "dv-akis-5xx": ("akis-5xx", "pencere_baslangic"),
              "dv-akis-yavas-yol": ("akis-yavas-yol", "pencere_baslangic")}
for kimlik, (baslik, zaman) in GORUNUMLER.items():
    istek("POST", "/api/data_views/data_view", {"override": True, "data_view": {
        "id": kimlik, "title": baslik, "name": baslik, "timeFieldName": zaman}})
    print(f"✓ veri görünümü: {baslik}")


def tarih(alan, aralik="auto"):
    return {"operationType": "date_histogram", "sourceField": alan, "dataType": "date", "isBucketed": True,
            "label": alan, "params": {"interval": aralik, "includeEmptyRows": True}}


def terimler(alan, etiket, sirala, boyut=10):
    return {"operationType": "terms", "sourceField": alan, "dataType": "string", "isBucketed": True, "label": etiket,
            "params": {"size": boyut, "orderBy": {"type": "column", "columnId": sirala}, "orderDirection": "desc"}}


def sayim(etiket):
    return {"operationType": "count", "sourceField": "___records___", "dataType": "number", "isBucketed": False,
            "label": etiket}


def en_cok(alan, etiket):
    return {"operationType": "max", "sourceField": alan, "dataType": "number", "isBucketed": False, "label": etiket}


def lens(kimlik, baslik, dv, kolonlar, sira, katman, sorgu=""):
    istek("POST", f"/api/saved_objects/lens/{kimlik}?overwrite=true", {
        "attributes": {"title": baslik, "visualizationType": "lnsXY", "state": {
            "datasourceStates": {"formBased": {"layers": {"L1": {"columns": kolonlar, "columnOrder": sira,
                                                                 "incompleteColumns": {}}}}},
            "visualization": {"legend": {"isVisible": True, "position": "right"},
                              "preferredSeriesType": katman["seriesType"], "layers": [katman]},
            "query": {"query": sorgu, "language": "kuery"}, "filters": []}},
        "references": [{"type": "index-pattern", "id": dv, "name": "indexpattern-datasource-layer-L1"}]})
    print(f"✓ görsel: {baslik}")


lens("bsm461-istek-zaman", "İstek sayısı — zaman ve durum sınıfı", "dv-web-loglari",
     {"x": tarih("olay_zamani"), "s": terimler("durum_sinifi", "Durum sınıfı", "y", 5), "y": sayim("İstek sayısı")},
     ["x", "s", "y"],
     {"layerId": "L1", "layerType": "data", "seriesType": "bar_stacked", "xAccessor": "x", "splitAccessor": "s",
      "accessors": ["y"]})
lens("bsm461-5xx-yol", "5xx sayısı — yol kalıbı (en çok 10)", "dv-web-loglari",
     {"x": terimler("yol_kalibi", "Yol kalıbı", "y"), "y": sayim("5xx sayısı")}, ["x", "y"],
     {"layerId": "L1", "layerType": "data", "seriesType": "bar_horizontal", "xAccessor": "x", "accessors": ["y"]},
     sorgu="durum >= 500")
lens("bsm461-akis-5xx", "Akış — 5 dk pencerede 5xx oranı ve eşik", "dv-akis-5xx",
     {"x": tarih("pencere_baslangic", "1m"), "y": en_cok("oran_5xx", "5xx oranı"), "e": en_cok("esik", "Eşik")},
     ["x", "y", "e"],
     {"layerId": "L1", "layerType": "data", "seriesType": "line", "xAccessor": "x", "accessors": ["y", "e"]})

paneller, refs = [], []
for i, (kimlik, x, y, w) in enumerate([("bsm461-istek-zaman", 0, 0, 48), ("bsm461-5xx-yol", 0, 15, 24),
                                      ("bsm461-akis-5xx", 24, 15, 24)], start=1):
    paneller.append({"panelIndex": str(i), "gridData": {"x": x, "y": y, "w": w, "h": 15, "i": str(i)},
                     "type": "lens", "panelRefName": f"panel_{i}", "embeddableConfig": {}, "version": "8.15.3"})
    refs.append({"name": f"panel_{i}", "type": "lens", "id": kimlik})
istek("POST", "/api/saved_objects/dashboard/bsm461-pano?overwrite=true", {
    "attributes": {"title": "BSM461 — Web logları (grup B231210020)", "panelsJSON": json.dumps(paneller),
                   "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
                   "timeRestore": True, "timeFrom": "now-3d", "timeTo": "now",
                   "refreshInterval": {"pause": False, "value": 30000},  # akış verisi 30 sn tetikle gelir
                   "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                       {"query": {"query": "", "language": "kuery"}, "filter": []})}},
    "references": refs})
print("✓ pano: http://localhost:5601/app/dashboards#/view/bsm461-pano")
