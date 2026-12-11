"""Tablero local de vigilancia provincial de HidroVigía."""

from html import escape
from pathlib import Path

import streamlit as st

import calendario
from datos import (ENFERMEDADES, NIVELES, ErrorHdfs, cargar_alertas, cargar_geometria,
                   cargar_serie, corte_provincial)
from graficos import COLORES, mapa, serie_temporal


st.set_page_config(page_title="HidroVigía · Riesgo provincial", layout="wide")
st.html(Path(__file__).with_name("estilo.css"))
st.html("""
<header class="portada">
  <div class="marca">HidroVigía</div>
  <h1>Riesgo de brote por provincia</h1>
  <p>Ecuador · Pronóstico a 2–4 semanas</p>
</header>
""")


def porcentaje(valor):
    return f"{valor:.1%}".replace(".", ",")


def tarjetas(corte, total_provincias):
    cantidades = corte["nivel"].value_counts().to_dict()
    cantidades["sin_alerta"] = total_provincias - len(corte)
    tarjetas_html = "".join(
        f'<div class="resumen-celda"><i style="background:{COLORES[nivel]}"></i>'
        f'<span>{("Riesgo " + etiqueta.lower()) if nivel != "sin_alerta" else etiqueta}</span>'
        f'<strong>{cantidades.get(nivel, 0)}</strong></div>'
        for nivel, etiqueta in NIVELES.items()
    )
    st.html(f'<div class="resumen" aria-label="Provincias por nivel de riesgo">{tarjetas_html}</div>')


def ranking(corte, provincias, seleccion):
    filas = []
    for puesto, f in enumerate(corte.itertuples(), start=1):
        nombre = escape(provincias[f.provincia_cod]["nombre"])
        nivel = NIVELES[f.nivel]
        clase = ' class="fila-activa"' if f.provincia_cod == seleccion else ""
        filas.append(f'<tr{clase}><td>{puesto:02}</td><th scope="row">{nombre}</th>'
                     f'<td><span class="nivel nivel-{f.nivel}">{nivel}</span></td>'
                     f'<td>{porcentaje(f.probabilidad)}</td></tr>')
    st.html('<div class="ranking" tabindex="0" aria-label="Ranking completo de provincias">'
            '<table><thead><tr><th scope="col">Pos.</th><th scope="col">Provincia</th>'
            '<th scope="col">Riesgo</th><th scope="col">Prob.</th></tr></thead>'
            f'<tbody>{"".join(filas)}</tbody></table></div>')


def filtros(alertas, provincias):
    opciones = st.columns([1.0, 1.3, 1.15, 1.55])
    enfermedad = opciones[0].selectbox("Enfermedad", tuple(ENFERMEDADES), format_func=ENFERMEDADES.get, key="enfermedad")
    datos = alertas.loc[alertas["enfermedad"] == enfermedad]
    if datos.empty:
        st.info("Todavía no hay alertas para esta enfermedad.")
        return None

    reproducciones = datos.groupby("reproduccion_id")["_modificado"].max().sort_values(ascending=False).index.tolist()
    reproduccion = opciones[1].selectbox("Reproducción", reproducciones, key="reproduccion")
    semanas = sorted(set(datos.loc[datos["reproduccion_id"] == reproduccion, ["anio", "semana_epi"]]
                         .itertuples(index=False, name=None)), reverse=True)
    semana = opciones[2].selectbox("Semana epidemiológica", [None, *semanas], key="semana",
                                   format_func=lambda v: "Última disponible" if v is None else calendario.etiqueta(*v))
    provincia = opciones[3].selectbox("Provincia para la gráfica", sorted(provincias, key=lambda c: provincias[c]["nombre"]),
                                      format_func=lambda c: provincias[c]["nombre"], key="provincia")
    return enfermedad, reproduccion, semana or semanas[0], provincia


def panel_provincias(corte, provincias, provincia):
    tarjetas(corte, len(provincias))
    izquierda, derecha = st.columns([1.48, 1], gap="medium")
    with izquierda.container(border=True, key="panel_mapa"):
        st.subheader("Mapa de riesgo")
        st.caption("Pasa el cursor por una provincia para ver su probabilidad.")
        st.plotly_chart(mapa(provincias, corte, provincia), width="stretch", theme=None,
                        config={"displayModeBar": False}, key="mapa_riesgo")
    with derecha.container(border=True, key="panel_ranking"):
        st.subheader("Ranking de alertas")
        st.caption(f"{len(corte)} provincias ordenadas por probabilidad de brote")
        ranking(corte, provincias, provincia)


def panel_serie(provincias, provincia, enfermedad, semana):
    with st.container(border=True, key="panel_serie"):
        titulo, intervalos = st.columns([3.3, 1.1], vertical_alignment="center")
        titulo.subheader("Casos vs. lluvia")
        titulo.caption(f"{provincias[provincia]['nombre']} · {ENFERMEDADES[enfermedad]}")
        longitud = intervalos.selectbox("Ventana histórica", [26, 52, 104], index=2, key="ventana",
                                       format_func=lambda n: f"Últimas {n} semanas")
        try:
            serie = cargar_serie(provincia, enfermedad, semana, longitud)
        except ErrorHdfs as error:
            st.warning(f"No se pudo actualizar la serie semanal. {error}")
            return
        st.plotly_chart(serie_temporal(serie, ENFERMEDADES[enfermedad]), width="stretch", theme=None,
                        config={"displaylogo": False}, key="serie_casos_lluvia")
        informadas = int(serie["casos"].count())
        lluvia = int(serie["lluvia"].count())
        if informadas == 0:
            st.caption(f"Sin semanas con casos verificados en este período. Lluvia disponible en {lluvia} de {longitud} semanas.")
        else:
            st.caption(f"Casos verificados en {informadas} de {longitud} semanas · Lluvia disponible en {lluvia} de {longitud}.")


@st.fragment(run_every=15)
def dashboard():
    try:
        alertas = cargar_alertas()
        if alertas.empty:
            st.info("Todavía no hay alertas en HDFS. El panel se actualizará cuando Spark publique el primer lote.")
            return
        provincias = cargar_geometria()
    except ErrorHdfs as error:
        st.error(f"El panel no pudo leer sus fuentes. {error}")
        return

    elegidos = filtros(alertas, provincias)
    if elegidos is None:
        return
    enfermedad, reproduccion, semana, provincia = elegidos
    corte = corte_provincial(alertas, reproduccion, enfermedad, semana)
    corte = corte.loc[corte["provincia_cod"].isin(provincias)].drop_duplicates("provincia_cod")
    inicio = calendario.inicio_semana(*semana)
    st.caption(f"Semana {calendario.etiqueta(*semana)} · {inicio.strftime('%d/%m/%Y')} · "
               f"{ENFERMEDADES[enfermedad]} · Actualización cada 15 segundos")
    panel_provincias(corte, provincias, provincia)
    panel_serie(provincias, provincia, enfermedad, semana)


dashboard()
