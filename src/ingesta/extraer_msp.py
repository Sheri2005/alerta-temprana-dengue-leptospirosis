"""Extracción de casos por provincia desde las gacetas PDF del MSP (pdfplumber) -> casos semanales.

Las gacetas (exportaciones de Tableau) traen una tabla «PROVINCIA | SE 01-(N-1) | SE N | Total».
En el texto plano esos números se mezclan con las etiquetas del mapa, así que la tabla se lee por
COLUMNAS: se ubica el encabezado, se toma la posición horizontal de cada columna y cada número se
asigna a la columna que tiene encima. Una celda vacía significa 0 casos.

  - Con columna «SE N»: los casos de esa semana se leen directamente.
  - Si la gaceta solo trae el acumulado («SE 1 a N | Total», formatos antiguos), la incidencia semanal
    es la diferencia con la gaceta de la semana anterior; las diferencias negativas (correcciones del MSP)
    quedan vacías, nunca en cero.
  - Control de calidad: la suma de las provincias se compara con la fila «Total» de la misma tabla.
Salidas: data/raw/casos_msp_extraidos.csv (detalle por gaceta) y data/raw/casos_msp_semanal.csv.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pandas as pd
import pdfplumber

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from comun import NOMBRE, RAW, clave_provincia, normalizar  # noqa: E402

TITULOS = {"dengue": "DENGUE", "leptospirosis": "LEPTOSPIR"}
ENTERO = re.compile(r"^\d{1,3}(?:\.\d{3})+$|^\d+$")


def entero(t: str):
    t = t.strip()
    return int(t.replace(".", "")) if ENTERO.match(t) else None


def palabras_de(pagina, hueco=1.5):
    """Arma las palabras desde los caracteres, agrupando por altura exacta.

    En algunas gacetas dos renglones de la tabla se superponen en el flujo del PDF y extract_words
    intercala sus letras y dígitos ('238582' = 288 y 352); agrupar por la altura de cada carácter
    los separa.
    """
    renglones = {}
    for c in pagina.chars:
        if c["text"].strip():
            renglones.setdefault(round(c["top"], 1), []).append(c)
    palabras = []
    for top, cs in renglones.items():
        actual = None
        for c in sorted(cs, key=lambda c: c["x0"]):
            if actual and c["x0"] - actual["x1"] <= hueco:
                actual["text"] += c["text"]
                actual["x1"] = max(actual["x1"], c["x1"])
                actual["bottom"] = max(actual["bottom"], c["bottom"])
            else:
                actual = dict(text=c["text"], x0=c["x0"], x1=c["x1"], top=c["top"], bottom=c["bottom"])
                palabras.append(actual)
    return palabras


def unir_digitos(palabras):
    """Une dígitos sueltos del mismo renglón ('4' '9' '6' -> '496'): artefacto de renglones superpuestos."""
    salida = []
    for w in sorted(palabras, key=lambda w: (round(w["top"]), w["x0"])):
        p = salida[-1] if salida else None
        if (p and re.fullmatch(r"[\d.]+", p["text"]) and re.fullmatch(r"[\d.]+", w["text"])
                and abs(p["top"] - w["top"]) < 1 and -0.5 <= w["x0"] - p["x1"] <= 1.0):
            salida[-1] = dict(p, text=p["text"] + w["text"], x1=max(p["x1"], w["x1"]))
        else:
            salida.append(dict(w))
    return salida


def lineas(palabras, tol=3):
    """Agrupa palabras por renglón (coordenada top)."""
    filas = []
    for w in sorted(palabras, key=lambda w: (w["top"], w["x0"])):
        if filas and abs(filas[-1][0]["top"] - w["top"]) <= tol:
            filas[-1].append(w)
        else:
            filas.append([w])
    return [sorted(f, key=lambda w: w["x0"]) for f in filas]


def frases(ws, hueco=8):
    """Une palabras contiguas de un renglón en frases (columnas del encabezado)."""
    grupos = []
    for w in ws:
        if grupos and w["x0"] - grupos[-1][-1]["x1"] <= hueco:
            grupos[-1].append(w)
        else:
            grupos.append([w])
    return [dict(texto=" ".join(x["text"] for x in g), x0=g[0]["x0"], x1=g[-1]["x1"]) for g in grupos]


def encabezados(palabras):
    """Renglones «PROVINCIA/Prov ... SE ... Total»: devuelve (top, x de PROVINCIA, columnas)."""
    for fila in lineas(palabras):
        textos = [normalizar(w["text"]) for w in fila]
        if not any(t.startswith("PROV") for t in textos):
            continue
        ix = next(i for i, t in enumerate(textos) if t.startswith("PROV"))
        resto = [w for w in fila[ix + 1:] if normalizar(w["text"]) not in ("DOMIC", "DOMICILIO")]
        cols = frases(resto)
        if "TOTAL" not in textos:
            # Formato 2020: una sola columna «SE 1 a SE N» con el acumulado del año.
            if cols and re.match(r"SE\s*\d+\s*A\s*(SE\s*)?\d+$", cols[0]["texto"].strip(), re.I):
                yield fila[ix]["top"], fila[ix]["x0"], cols[:1]
            continue
        fin = next((i for i, c in enumerate(cols) if normalizar(c["texto"]).endswith("TOTAL")), None)
        if fin is None:
            continue
        cols = cols[:fin + 1]  # a la derecha de «Total» están las etiquetas del mapa
        if not any(re.search(r"\d", c["texto"]) for c in cols):
            continue  # p. ej. la tabla «por tipo de dengue»
        yield fila[ix]["top"], fila[ix]["x0"], cols


def tipo_columna(texto: str) -> str:
    t = normalizar(texto)
    if t.endswith("TOTAL"):
        return "total"
    if (re.search(r"\d+\s*(A|-|AL)\s*(SE\s*)?\d+", texto, re.I) or re.search(r"\d+ A \d+", t)):
        return "previo"  # rango de semanas: acumulado anterior (o acumulado si no hay columna semanal)
    return "semana" if re.search(r"\d", texto) else "otro"


def leer_tabla(palabras, top, x_prov, cols):
    """Lee la tabla anclándose en cada nombre de provincia de la primera columna.

    Solo se toman los números a la misma altura que el nombre (±2,5 pt) y dentro del ancho de las
    columnas; así no se mezclan las etiquetas del mapa, que están a la derecha y algo desplazadas.
    """
    limite_nombre = cols[0]["x0"] - 2
    borde_derecho = cols[-1]["x1"] + 15
    centros = [((c["x0"] + c["x1"]) / 2, c) for c in cols]
    abajo = [w for w in palabras if w["top"] > top + 3]
    nombres = lineas([w for w in abajo if x_prov - 15 <= w["x0"] < limite_nombre and entero(w["text"]) is None], tol=1.5)
    numeros = [w for w in abajo if entero(w["text"]) is not None and limite_nombre <= w["x0"] < borde_derecho]
    filas, total_tabla = {}, None
    for nombre in nombres:
        texto_nombre = " ".join(w["text"] for w in nombre)
        y = (nombre[0]["top"] + nombre[0]["bottom"]) / 2
        valores = {}
        for w in numeros:
            if abs((w["top"] + w["bottom"]) / 2 - y) > 2.5:
                continue
            xc = (w["x0"] + w["x1"]) / 2
            dist, col = min(((abs(xc - c), col) for c, col in centros), key=lambda t: t[0])
            if dist <= max(col["x1"] - col["x0"], 20):
                valores.setdefault(tipo_columna(col["texto"]), entero(w["text"]))
        if normalizar(texto_nombre).startswith("TOTAL"):
            total_tabla = valores.get("total", valores.get("previo") if len(cols) == 1 else None)
            break  # fin de la tabla
        clave = clave_provincia(texto_nombre)
        if clave and valores and clave not in filas:
            filas[clave] = valores
    return filas, total_tabla


def extraer(pdf: Path, enfermedad: str) -> list[dict]:
    """Prueba dos formas de armar las palabras y se queda con la que cuadra con el total del MSP."""
    def puntaje(r):
        if not r:
            return (0, float("-inf"), 0)
        total, suma = r[0]["total_tabla"], r[0]["suma_provincias"]
        return (int(total == suma), -abs(total - suma) if total is not None else float("-inf"), len(r))

    lecturas = []
    for modo in ("pdfplumber", "caracteres"):
        r = _extraer(pdf, enfermedad, modo)
        if r and r[0]["total_tabla"] == r[0]["suma_provincias"]:
            return r
        lecturas.append(r)
    mejor = max(lecturas, key=puntaje)
    if enfermedad == "dengue" and (not mejor or mejor[0]["total_tabla"] is None):
        tasas = extraer_tasas(pdf)  # formato 2025-2026; también cuando se leyó una tabla sin total
        if len(tasas) >= 20:
            mejor = tasas
    return mejor


NUM = re.compile(r"^\d{1,3}(?:\.\d{3})*(?:,\d+)?$")


def _numero(t: str) -> float:
    return float(t.replace(".", "").replace(",", "."))


def extraer_tasas(pdf: Path) -> list[dict]:
    """Formato 2025-2026: tabla «Tasa de incidencia ... por provincia» (DCSA/DG/DSSA).

    El último número de cada renglón es el acumulado del año: casos (2026, entero) o tasa por 100 000
    habitantes (2025, con decimales), que se convierte a casos con la población del Censo 2022.
    """
    from comun import provincias
    pob = provincias().set_index("provincia").poblacion_2022.to_dict()
    with pdfplumber.open(pdf) as doc:
        for n, pagina in enumerate(doc.pages, 1):
            texto = pagina.extract_text() or ""
            if "DENGUE" not in normalizar(texto) or not re.search(r"PROVINCIA\s+(DCSA|SE)", texto):
                continue
            m = re.search(r"SE\s*1\s*-\s*\d+\s+SE\s*-?\s*(\d+)", texto)
            se_pdf = int(m.group(1)) if m else None
            dentro, filas, total = False, {}, None
            for linea in texto.splitlines():
                if re.match(r"PROVINCIA\s+(DCSA|SE)", linea):
                    dentro = True
                    continue
                if not dentro:
                    continue
                tokens = linea.split()
                nombre = []
                while tokens and not NUM.match(tokens[0]):
                    nombre.append(tokens.pop(0))
                if not nombre or not tokens or not all(NUM.match(t) for t in tokens):
                    if filas and not nombre:
                        break
                    continue
                if normalizar(" ".join(nombre)).startswith("TOTAL"):
                    total = tokens
                    break
                clave = clave_provincia(" ".join(nombre))
                if not clave or clave in filas:
                    continue
                ultimo = tokens[-1]
                if "," in ultimo:  # tasa por 100 000 habitantes
                    acum = round(_numero(ultimo) * pob[NOMBRE[clave]] / 100000)
                else:
                    acum = int(_numero(ultimo))
                filas[clave] = acum
            if len(filas) >= 10:
                suma = sum(filas.values())
                tot = int(_numero(total[-1])) if total and "," not in total[-1] else None
                return [dict(provincia=NOMBRE[k], casos_semana=None, acumulado=v, metodo="tabla_tasas", pagina=n,
                             total_tabla=tot, suma_provincias=suma, se_pdf=se_pdf) for k, v in filas.items()]
    return []


def _extraer(pdf: Path, enfermedad: str, modo: str) -> list[dict]:
    with pdfplumber.open(pdf) as doc:
        for n, pagina in enumerate(doc.pages, 1):
            texto = normalizar(pagina.extract_text() or "")
            if TITULOS[enfermedad] not in texto:
                continue
            palabras = unir_digitos(palabras_de(pagina) if modo == "caracteres"
                                    else pagina.extract_words(x_tolerance=1.5, y_tolerance=2))
            for top, x_prov, cols in encabezados(palabras):
                filas, total_tabla = leer_tabla(palabras, top, x_prov, cols)
                if len(filas) < 1:
                    continue
                hay_semana = any(tipo_columna(c["texto"]) == "semana" for c in cols)
                salida = []
                for clave, v in filas.items():
                    acumulado = v.get("total", v.get("previo"))
                    semana = v.get("semana", 0) if hay_semana else None
                    if hay_semana and "total" in v and "previo" not in v and "semana" not in v:
                        semana = 0
                    salida.append(dict(provincia=NOMBRE[clave], casos_semana=semana, acumulado=acumulado,
                                       metodo="tabla_semana" if hay_semana else "tabla_acumulado", pagina=n))
                suma = sum(r["acumulado"] or 0 for r in salida)
                for r in salida:
                    r["total_tabla"], r["suma_provincias"] = total_tabla, suma
                return salida
    return []


def semanal(det: pd.DataFrame) -> pd.DataFrame:
    """Incidencia semanal por provincia. Una provincia ausente de una tabla tiene 0 casos ese año hasta esa SE."""
    det = det.assign(completa=det.total_tabla.isna() | (det.total_tabla == det.suma_provincias))
    # Control de plausibilidad: en algunas gacetas la columna leída como «SE N» es en realidad el
    # acumulado anterior (la suma de la «semana» se acerca al acumulado). Ahí la columna semanal se
    # descarta y la incidencia sale de la diferencia de acumulados entre gacetas consecutivas.
    tot = det.groupby(["enfermedad", "anio", "se"]).agg(s_sem=("casos_semana", "sum"), s_acum=("acumulado", "sum"))
    dudosa = tot[(tot.s_acum > 0) & (tot.s_sem > 0.6 * tot.s_acum) & (tot.index.get_level_values("se") > 2)].index
    marca = det.set_index(["enfermedad", "anio", "se"]).index.isin(dudosa)
    det.loc[marca, "casos_semana"] = float("nan")
    det.loc[marca, "metodo"] = "tabla_acumulado"
    det.loc[det.casos_semana > det.acumulado, "casos_semana"] = float("nan")
    # El acumulado del año no puede bajar mucho de una gaceta a la siguiente. Una gaceta cuyo acumulado
    # supera con holgura al de la siguiente trae otra tabla (p. ej., la SE 1 con el cierre del año
    # anterior) y se descarta.
    tg = det.groupby(["enfermedad", "anio", "se"]).acumulado.sum().reset_index().sort_values(["enfermedad", "anio", "se"])
    tg["siguiente"] = tg.groupby(["enfermedad", "anio"]).acumulado.shift(-1)
    fuera = tg[tg.siguiente.notna() & (tg.acumulado > 1.5 * tg.siguiente + 50)].set_index(["enfermedad", "anio", "se"]).index
    det = det[~det.set_index(["enfermedad", "anio", "se"]).index.isin(fuera)].copy()
    print(f"Gacetas descartadas por acumulado fuera de secuencia: {len(fuera)}")
    print(f"Gacetas con columna semanal descartada por no plausible: {len(dudosa)}")
    gacetas = det[["enfermedad", "anio", "se", "metodo", "completa"]].drop_duplicates(["enfermedad", "anio", "se"])
    completo = gacetas.assign(k=1).merge(pd.DataFrame({"provincia": list(NOMBRE.values()), "k": 1}), on="k").drop(columns="k")
    d = completo.merge(det.drop(columns=["metodo", "completa"]), on=["enfermedad", "anio", "se", "provincia"], how="left")
    # Provincia ausente de una tabla COMPLETA (suma = Total del MSP): 0 casos. En una tabla incompleta
    # (algún renglón ilegible) la provincia ausente queda vacía: no se sabe cuántos casos tuvo.
    ausente = d.acumulado.isna()
    d.loc[ausente & d.completa, "acumulado"] = 0
    d.loc[ausente & d.completa & (d.metodo == "tabla_semana"), "casos_semana"] = 0
    filas = []
    for (enf, prov, anio), g in d.sort_values("se").groupby(["enfermedad", "provincia", "anio"]):
        prev_se, prev_acum = 0, 0.0
        for r in g.itertuples():
            casos = r.casos_semana
            if pd.isna(casos):
                casos = r.acumulado - prev_acum if r.se == prev_se + 1 and pd.notna(r.acumulado) else None
            if casos is not None and casos < 0:
                casos = None  # corrección del MSP: no se inventa el valor
            filas.append(dict(enfermedad=enf, provincia=prov, anio=int(anio), semana=int(r.se), casos=casos,
                              acumulado=r.acumulado, metodo=r.metodo))
            if pd.notna(r.acumulado):
                prev_se, prev_acum = r.se, r.acumulado
    return pd.DataFrame(filas)


if __name__ == "__main__":
    man = pd.read_csv(RAW / "msp" / "manifiesto.csv")
    man = man[man.ruta.notna() & (man.ruta != "")]
    detalle, sin_tabla = [], []
    for i, r in enumerate(man.itertuples(), 1):
        try:
            filas = extraer(RAW.parent / r.ruta, r.enfermedad)
        except Exception as e:
            print(f"  ERROR {r.ruta}: {e}", flush=True)
            filas = []
        if not filas:
            sin_tabla.append(r.ruta)
        for f in filas:
            detalle.append(dict(enfermedad=r.enfermedad, anio=r.anio, se=r.se, url=r.url, **f))
        ok = "OK" if filas and filas[0]["total_tabla"] in (None, filas[0]["suma_provincias"]) else "revisar"
        print(f"  [{i}/{len(man)}] {r.enfermedad} {r.anio} SE{r.se:02d}: {len(filas)} provincias "
              f"({filas[0]['metodo'] if filas else 'sin tabla'}) {ok if filas else ''}", flush=True)
    det = pd.DataFrame(detalle)
    if "se_pdf" in det:  # la SE impresa en la gaceta manda sobre el nombre del archivo
        det["se"] = det.se_pdf.fillna(det.se).astype(int)
        det = det.drop(columns="se_pdf").drop_duplicates(["enfermedad", "anio", "se", "provincia"])
    det.to_csv(RAW / "casos_msp_extraidos.csv", index=False)
    s = semanal(det)
    s.to_csv(RAW / "casos_msp_semanal.csv", index=False)
    cob = s.dropna(subset=["casos"]).groupby(["enfermedad", "anio"]).agg(semanas=("semana", "nunique"), casos=("casos", "sum"))
    print(f"\nGacetas sin tabla legible: {len(sin_tabla)}")
    print("Cobertura (semanas con dato y casos sumados):\n" + cob.to_string())
