"""Tablero de alerta temprana: mapa de riesgo, ranking de intervención y casos frente a la lluvia."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

D = Path(os.environ.get("DATOS_DIR", "/app/data"))
COLORES = {"alto": "#d64545", "medio": "#f0a202", "bajo": "#3a9d5d"}
ICONO = {"alto": "🔴 Alto", "medio": "🟠 Medio", "bajo": "🟢 Bajo"}
NOMBRE_ENF = {"dengue": "Dengue", "leptospirosis": "Leptospirosis"}
NOMBRE_MODELO = {"RF": "Random Forest", "GBT": "Gradient-Boosted Trees", "Base (canal t-1)": "Línea base (canal t-1)"}
MESES = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"]

st.set_page_config(page_title="Alerta temprana post-inundación · Ecuador", page_icon="🌧️", layout="wide")
st.markdown("""
<style>
  .block-container {padding-top: 1.6rem; max-width: 1400px;}
  h1 {font-size: 1.9rem !important; margin-bottom: 0 !important;}
  .sub {color: #5f6b7a; font-size: 1.02rem; margin: .2rem 0 1rem 0;}
  .tarjeta {border-radius: 12px; padding: 14px 18px; background: #ffffff; border: 1px solid #e4e8ee;
            box-shadow: 0 1px 3px rgba(16,24,40,.06); height: 100%;}
  .tarjeta .t {color: #5f6b7a; font-size: .85rem; text-transform: uppercase; letter-spacing: .03em;}
  .tarjeta .v {font-size: 2rem; font-weight: 700; line-height: 1.2; color: #1d2939;}
  .tarjeta .d {color: #5f6b7a; font-size: .85rem;}
  .nota {background: #f4f7fb; border-left: 4px solid #3b6fb6; padding: 10px 14px; border-radius: 6px;
         color: #344054; font-size: .95rem; margin: .4rem 0 1rem 0;}
  .prioridad {background: #fdf0f0; border-left: 4px solid #d64545; padding: 10px 14px; border-radius: 6px;
              color: #344054; font-size: .95rem; margin-top: .6rem;}
</style>""", unsafe_allow_html=True)


def tarjeta(col, titulo, valor, detalle="", color="#1d2939"):
    col.markdown(f'<div class="tarjeta"><div class="t">{titulo}</div>'
                 f'<div class="v" style="color:{color}">{valor}</div><div class="d">{detalle}</div></div>',
                 unsafe_allow_html=True)


def fecha_txt(f):
    f = pd.Timestamp(f)
    return f"{f.day} {MESES[f.month - 1]} {f.year}"


@st.cache_data(ttl=10)
def leer(nombre, **kw):
    p = D / nombre
    return pd.read_csv(p, **kw) if p.exists() else None


@st.cache_data
def geojson():
    p = D / "provincias.geojson"
    if not p.exists():
        return None
    g = json.loads(p.read_text(encoding="utf-8"))
    g["features"] = [f for f in g["features"] if f["properties"]["provincia"] != "Galápagos"]
    return g


st.title("🌧️ Alerta temprana de brotes después de inundaciones")
st.markdown('<div class="sub">Riesgo de brote de <b>dengue</b> y <b>leptospirosis</b> por provincia, '
            'con 2 a 4 semanas de anticipación. Datos: MSP, CHIRPS, ERA5 y Sentinel-1. '
            'Prototipo académico: no reemplaza la vigilancia oficial del MSP.</div>', unsafe_allow_html=True)

hist = leer("alertas_historial.csv")
if hist is None or hist.empty:
    st.info("Esperando las primeras alertas de Spark Structured Streaming (tópico alertas-riesgo)…")
    st.stop()
h = leer("historico.csv", parse_dates=["fecha"])
hist["fecha"] = pd.to_datetime(hist.fecha)

enf = st.radio("Enfermedad", ["dengue", "leptospirosis"], format_func=NOMBRE_ENF.get, horizontal=True)
he = hist[hist.enfermedad == enf]
if he.empty:
    st.info(f"Aún no llegan alertas de {NOMBRE_ENF[enf].lower()}.")
    st.stop()
ultima = he.fecha.max()
a = (he[he.fecha == ultima].sort_values("emitida").drop_duplicates("provincia", keep="last")
     .sort_values("riesgo", ascending=False).reset_index(drop=True))
n = a.nivel.value_counts()
umbral, modelo = float(a.umbral.iloc[0]), a.modelo.iloc[0]

c1, c2, c3, c4 = st.columns(4)
tarjeta(c1, "Semana analizada", f"SE {int(a.semana.iloc[0])} · {int(a.anio.iloc[0])}",
        f"Inicio {fecha_txt(ultima)} · se predice la {a.semana_objetivo.iloc[0]}")
tarjeta(c2, "Riesgo alto", f"{n.get('alto', 0)} provincias", "Probabilidad ≥ umbral del modelo", COLORES["alto"])
tarjeta(c3, "Riesgo medio", f"{n.get('medio', 0)} provincias", "Entre la mitad del umbral y el umbral", COLORES["medio"])
tarjeta(c4, "Riesgo bajo", f"{n.get('bajo', 0)} provincias", "Por debajo de la mitad del umbral", COLORES["bajo"])

st.markdown(f'<div class="nota">ℹ️ <b>Cómo leer este tablero.</b> Cada semana llegan por Kafka los casos y el clima; '
            f'Spark calcula la probabilidad de que la provincia supere su <b>canal endémico</b> (media + 2 desviaciones '
            f'estándar) en las próximas 2 a 4 semanas. Modelo en uso: <b>{NOMBRE_MODELO.get(modelo, modelo)}</b>, '
            f'umbral de alerta {umbral:.0%} (elegido para priorizar la detección de brotes).</div>',
            unsafe_allow_html=True)

izq, der = st.columns([1.05, 1])
with izq:
    st.subheader("Mapa de riesgo por provincia")
    g = geojson()
    if g is None:
        st.warning("Falta data/provincias.geojson (se descarga con src/ingesta/geo.py).")
    else:
        m = a.assign(Nivel=a.nivel.map(ICONO), Probabilidad=(a.riesgo * 100).round(1))
        fig = px.choropleth_mapbox(
            m, geojson=g, locations="provincia", featureidkey="properties.provincia", color="nivel",
            color_discrete_map=COLORES, category_orders={"nivel": ["alto", "medio", "bajo"]},
            mapbox_style="white-bg", center={"lat": -1.55, "lon": -78.35}, zoom=5.35, opacity=0.72,
            hover_name="provincia",
            hover_data={"nivel": False, "provincia": False, "Nivel": True, "Probabilidad": ":.1f",
                        "casos": True, "lluvia": ":.0f", "agua": ":.2f"},
            labels={"Probabilidad": "Prob. de brote (%)", "casos": "Casos última semana",
                    "lluvia": "Lluvia (mm)", "agua": "Agua estancada (%)"})
        fig.update_traces(marker_line_width=0.8, marker_line_color="white")
        fig.update_layout(height=560, margin=dict(l=0, r=0, t=0, b=0),
                          legend=dict(title="Nivel de riesgo", orientation="h", y=1.02, x=0, bgcolor="rgba(255,255,255,.8)"))
        fig.for_each_trace(lambda t: t.update(name={"alto": "Alto", "medio": "Medio", "bajo": "Bajo"}.get(t.name, t.name)))
        st.plotly_chart(fig, use_container_width=True)
        st.caption("Galápagos aparece en el ranking; el mapa muestra el Ecuador continental.")

with der:
    st.subheader("Ranking de intervención")
    r = a.assign(Nivel=a.nivel.map(ICONO), riesgo=(a.riesgo * 100).round(1))
    r.index = r.index + 1
    st.dataframe(
        r[["provincia", "Nivel", "riesgo", "casos", "lluvia", "agua"]],
        height=490, use_container_width=True,
        column_config={
            "provincia": st.column_config.TextColumn("Provincia", width="medium"),
            "Nivel": st.column_config.TextColumn("Riesgo"),
            "riesgo": st.column_config.ProgressColumn("Prob. de brote", min_value=0, max_value=100, format="%.0f%%"),
            "casos": st.column_config.NumberColumn("Casos (semana)", format="%d"),
            "lluvia": st.column_config.NumberColumn("Lluvia (mm)", format="%.0f"),
            "agua": st.column_config.NumberColumn("Agua estancada (%)", format="%.2f"),
        })
    altos = a[a.nivel == "alto"].provincia.tolist()
    if altos:
        st.markdown(f'<div class="prioridad">🎯 <b>Prioridad de intervención:</b> {", ".join(altos[:5])}'
                    f'{" y otras " + str(len(altos) - 5) if len(altos) > 5 else ""}. Fumigación, brigadas y '
                    f'campañas de prevención deberían empezar por estas provincias.</div>', unsafe_allow_html=True)
    else:
        st.markdown('<div class="nota">No hay provincias en riesgo alto esta semana.</div>', unsafe_allow_html=True)

st.divider()
st.subheader("Casos frente a la lluvia")
ci, cd = st.columns([1, 3])
prov = ci.selectbox("Provincia", a.provincia.tolist())
ci.markdown(f'<div class="nota">Las barras azules son la lluvia semanal y la línea roja los casos de '
            f'{NOMBRE_ENF[enf].lower()} reportados por el MSP. La zona sombreada es el periodo de prueba '
            f'(2025-2026), que el modelo no vio al entrenar. Los brotes suelen aparecer algunas semanas '
            f'después de las lluvias fuertes.</div>', unsafe_allow_html=True)
s = h[(h.provincia == prov) & (h.enfermedad == enf)].sort_values("fecha")
fig = go.Figure()
fig.add_vrect(x0=pd.Timestamp("2025-01-01"), x1=s.fecha.max(), fillcolor="#eef2f7", line_width=0, layer="below",
              annotation_text="Periodo de prueba", annotation_position="top left",
              annotation_font=dict(color="#5f6b7a", size=11))
fig.add_bar(x=s.fecha, y=s.lluvia, name="Lluvia semanal (mm)", marker_color="#9cc3e6", yaxis="y2", opacity=0.85)
fig.add_scatter(x=s.fecha, y=s.casos, name=f"Casos de {NOMBRE_ENF[enf].lower()}", mode="lines",
                line=dict(color="#d64545", width=2.2))
fig.update_layout(template="plotly_white", height=420, margin=dict(l=10, r=10, t=70, b=10),
                  hovermode="x unified", legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0),
                  yaxis=dict(title="Casos por semana", rangemode="tozero"),
                  yaxis2=dict(title="Lluvia (mm)", overlaying="y", side="right", showgrid=False, rangemode="tozero"),
                  title=dict(text=f"{prov} · {NOMBRE_ENF[enf]}", font=dict(size=15), y=0.98, yanchor="top"))
cd.plotly_chart(fig, use_container_width=True)

met = D / "metrics.json"
if met.exists():
    st.divider()
    st.subheader("¿Qué tan bien funciona el modelo?")
    mm = pd.DataFrame(json.loads(met.read_text(encoding="utf-8")))
    mm = mm[mm.enfermedad == enf]
    usado = mm[mm.modelo == modelo]
    if not usado.empty:
        u = usado.iloc[0]
        k1, k2, k3, k4 = st.columns(4)
        tarjeta(k1, "Brotes detectados (recall)", f"{u.recall:.0%}",
                f"De cada 10 brotes reales, el modelo anticipa {round(u.recall * 10)}")
        tarjeta(k2, "Alertas acertadas (precisión)", f"{u.precision:.0%}", "Alertas que sí terminaron en brote")
        tarjeta(k3, "F1", f"{u.f1:.2f}", "Equilibrio entre recall y precisión")
        tarjeta(k4, "AUC", f"{u.auc:.2f}", "0,5 = azar · 1 = perfecto")
    tabla = mm.assign(Modelo=mm.modelo.map(lambda x: NOMBRE_MODELO.get(x, x)))[
        ["Modelo", "umbral", "recall", "precision", "f1", "auc", "positivos", "n"]]
    st.dataframe(tabla, hide_index=True, use_container_width=True, column_config={
        "umbral": st.column_config.NumberColumn("Umbral", format="%.2f"),
        "recall": st.column_config.NumberColumn("Recall", format="%.3f"),
        "precision": st.column_config.NumberColumn("Precisión", format="%.3f"),
        "f1": st.column_config.NumberColumn("F1", format="%.3f"),
        "auc": st.column_config.NumberColumn("AUC", format="%.3f"),
        "positivos": st.column_config.NumberColumn("Semanas con brote", format="%d"),
        "n": st.column_config.NumberColumn("Semanas evaluadas", format="%d")})
    st.caption("Evaluación con datos de 2025-2026 que el modelo no vio al entrenar (validación temporal). "
               "Se prioriza el recall: en salud pública es peor no detectar un brote que dar una alerta de más.")

st.divider()
st.subheader("Alertas emitidas a lo largo del tiempo")
hh = (he.sort_values("emitida").drop_duplicates(["provincia", "fecha"], keep="last")
      .groupby(["fecha", "nivel"]).size().reset_index(name="provincias"))
fig = px.bar(hh, x="fecha", y="provincias", color="nivel", color_discrete_map=COLORES,
             category_orders={"nivel": ["alto", "medio", "bajo"]},
             labels={"fecha": "Semana", "provincias": "Número de provincias", "nivel": "Nivel"})
fig.update_layout(template="plotly_white", height=320, margin=dict(l=10, r=10, t=10, b=10), bargap=0.1,
                  legend=dict(orientation="h", y=1.1, x=0))
fig.for_each_trace(lambda t: t.update(name={"alto": "Alto", "medio": "Medio", "bajo": "Bajo"}.get(t.name, t.name)))
st.plotly_chart(fig, use_container_width=True)
st.caption(f"Cada barra es una semana reproducida por el productor de Kafka y procesada por Spark Structured "
           f"Streaming. Última alerta emitida: {str(a.emitida.max())[:19]}.")
if st.button("🔄 Actualizar"):
    st.cache_data.clear()
    st.rerun()
