"""Descarga de las gacetas epidemiológicas del MSP (dengue y leptospirosis), 2020 en adelante.

El MSP publica una página por año con los enlaces a las gacetas semanales; los nombres de los PDF
cambian de un año a otro, así que la semana (SE) se toma del texto del enlace o del nombre del archivo.
Cada descarga queda en data/raw/msp/manifiesto.csv con URL, año, SE y fecha de descarga (fecha de corte).
"""
from __future__ import annotations

import csv
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from html.parser import HTMLParser
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from comun import RAW  # noqa: E402

BASE = "https://www.salud.gob.ec"
PAGINAS = {
    "dengue": ["/gacetas-vectoriales-{a}/", "/gacetas-vectoriales-{a}-2/"],
    "leptospirosis": ["/gacetas-enfermedades-zoonoticas-{a}/", "/gacetas-zoonoticas-{a}/",
                      "/gaceta-zoonoticas-{a}/", "/gacetas-de-zoonoticas-{a}/", "/zoonoticas-{a}/"],
}
CABECERAS = {"User-Agent": "Mozilla/5.0 (proyecto academico de alerta temprana)"}
DESTINO = RAW / "msp"


class Enlaces(HTMLParser):
    def __init__(self):
        super().__init__()
        self.enlaces, self._href, self._texto = [], None, []

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self._href, self._texto = dict(attrs).get("href"), []

    def handle_data(self, data):
        if self._href:
            self._texto.append(data)

    def handle_endtag(self, tag):
        if tag == "a" and self._href:
            self.enlaces.append((self._href, " ".join(self._texto).strip()))
            self._href = None


def semana_de(texto: str, archivo: str) -> int | None:
    """'Gaceta Zoonóticas SE – 52 – 2024' -> 52; 'VECTORES-14_GACETA_2020.pdf' -> 14; 'VECTORES-0120.pdf' -> 1."""
    for fuente in (texto, archivo):
        m = re.search(r"SE\s*[–\-_ ]*\s*(\d{1,2})(?!\d)", fuente, re.I)
        if m:
            return int(m.group(1))
    nombre = re.sub(r"\.pdf$", "", archivo, flags=re.I)
    nombre = re.sub(r"(?<!\d)20(1\d|2\d)(?!\d)", " ", nombre)  # quita años de 4 cifras
    numeros = re.findall(r"\d+", nombre)
    if not numeros:
        return None
    n = numeros[0]
    return int(n[:2]) if len(n) == 4 else int(n) if len(n) <= 2 else None


def pdfs_del_anio(enfermedad: str, anio: int, sesion: requests.Session) -> list[dict]:
    for plantilla in PAGINAS[enfermedad]:
        url = BASE + plantilla.format(a=anio)
        try:
            r = sesion.get(url, timeout=60)
        except requests.RequestException:
            continue
        if r.status_code != 200:
            continue
        p = Enlaces()
        p.feed(r.text)
        filas = []
        for href, texto in p.enlaces:
            if not href.lower().endswith(".pdf") or "uploads" not in href:
                continue
            archivo = href.rsplit("/", 1)[-1]
            se = semana_de(texto, archivo)
            if se and 1 <= se <= 53:
                filas.append(dict(enfermedad=enfermedad, anio=anio, se=se, url=href, archivo=archivo, pagina=url))
        if filas:
            # Si una SE aparece dos veces (corrección), se queda la primera de la página (la más reciente).
            unicas = {}
            for f in filas:
                unicas.setdefault(f["se"], f)
            print(f"  {enfermedad} {anio}: {len(unicas)} gacetas en {url}", flush=True)
            return list(unicas.values())
    print(f"  {enfermedad} {anio}: no se encontró la página de gacetas", flush=True)
    return []


# Años de leptospirosis sin página anual (2020-2022): los PDF siguen estos nombres en /wp-content/uploads/AAAA/MM/.
NOMBRES_LEPTO = ["Leptospira-SE-{n}.pdf", "Leptospira-SE-{nn}.pdf", "Gaceta-Leptospira-SE-{n}.pdf",
                 "Gaceta-Leptospira-SE-{nn}.pdf", "Gaceta-Leptospira-{n}.pdf", "Gaceta-Leptospira-{nn}.pdf",
                 "Gaceta-Leptospira-{n}1.pdf", "Leptospira-SEM-{nn}.pdf", "Leptospira-SEM-{n}.pdf",
                 "Gaceta-Leptospira-SE-{nn}-{a}.pdf", "Leptospira-SE-{nn}-{a}.pdf"]


def buscar_por_patron(anio: int, sesion: requests.Session) -> list[dict]:
    """Prueba URL candidatas (nombre x mes de publicación) para cada SE; se queda con la primera que existe."""
    from datetime import timedelta
    from comun import inicio_se

    def una_semana(se: int):
        try:
            fin = inicio_se(anio, se) + timedelta(days=6)
        except ValueError:  # el año tiene 52 semanas epidemiológicas, no 53
            return None
        meses = sorted({((fin + timedelta(days=d)).year, (fin + timedelta(days=d)).month) for d in (3, 12, 25, 40)})
        for a, m in meses:
            for nombre in NOMBRES_LEPTO:
                archivo = nombre.format(n=se, nn=f"{se:02d}", a=anio)
                url = f"{BASE}/wp-content/uploads/{a}/{m:02d}/{archivo}"
                try:
                    r = sesion.head(url, timeout=30, allow_redirects=True)
                except requests.RequestException:
                    continue
                if r.status_code == 200 and "pdf" in r.headers.get("Content-Type", ""):
                    return dict(enfermedad="leptospirosis", anio=anio, se=se, url=url, archivo=archivo,
                                pagina="(búsqueda por patrón de nombre)")
        return None

    with ThreadPoolExecutor(8) as ex:
        halladas = [f for f in ex.map(una_semana, range(1, 54)) if f]
    print(f"  leptospirosis {anio}: {len(halladas)} gacetas por patrón de nombre", flush=True)
    return halladas


def descargar(fila: dict, sesion: requests.Session) -> dict:
    carpeta = DESTINO / fila["enfermedad"] / str(fila["anio"])
    carpeta.mkdir(parents=True, exist_ok=True)
    ruta = carpeta / f"SE{fila['se']:02d}.pdf"
    if not ruta.exists() or ruta.stat().st_size < 1000:
        for intento in range(4):
            try:
                r = sesion.get(fila["url"], timeout=180)
                r.raise_for_status()
                ruta.write_bytes(r.content)
                break
            except requests.RequestException as e:
                time.sleep(5 * (intento + 1))
                fila["error"] = str(e)
    fila["ruta"] = str(ruta.relative_to(RAW.parent)) if ruta.exists() else ""
    fila["descargado"] = datetime.now().isoformat(timespec="seconds")
    return fila


if __name__ == "__main__":
    anios = range(int(sys.argv[1]) if len(sys.argv) > 1 else 2020, datetime.now().year + 1)
    sesion = requests.Session()
    sesion.headers.update(CABECERAS)
    lista = []
    for enf in PAGINAS:
        for a in anios:
            halladas = pdfs_del_anio(enf, a, sesion)
            if not halladas and enf == "leptospirosis":
                halladas = buscar_por_patron(a, sesion)
            lista += halladas
    print(f"Descargando {len(lista)} gacetas...", flush=True)
    with ThreadPoolExecutor(6) as ex:
        hechas = list(ex.map(lambda f: descargar(f, sesion), lista))
    DESTINO.mkdir(parents=True, exist_ok=True)
    # Se fusiona con el manifiesto previo: si la web del MSP no responde en una corrida, no se pierde
    # el registro de lo ya descargado. La entrada nueva reemplaza a la previa de la misma gaceta.
    campos = ["enfermedad", "anio", "se", "url", "archivo", "pagina", "ruta", "descargado", "error"]
    todas = {}
    previo = DESTINO / "manifiesto.csv"
    if previo.exists():
        with open(previo, encoding="utf-8") as f:
            for r in csv.DictReader(f):
                todas[(r["enfermedad"], str(r["anio"]), str(int(r["se"])))] = r
        print(f"(manifiesto previo con {len(todas)} gacetas: se conservan y se actualizan)")
    for h in hechas:
        clave = (h["enfermedad"], str(h["anio"]), str(int(h["se"])))
        if h.get("ruta") or clave not in todas:
            todas[clave] = h
    with open(previo, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=campos, extrasaction="ignore")
        w.writeheader()
        w.writerows(sorted(todas.values(), key=lambda r: (r["enfermedad"], int(r["anio"]), int(r["se"]))))
    ok = sum(1 for h in hechas if h.get("ruta"))
    print(f"Gacetas descargadas: {ok}/{len(hechas)} (manifiesto en data/raw/msp/manifiesto.csv)")
