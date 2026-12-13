"""Tablero local de vigilancia provincial de HidroVigía."""

from html import escape
from pathlib import Path

import streamlit as st

import calendario
from datos import (ENFERMEDADES, NIVELES, ErrorHdfs, cargar_alertas, cargar_geometria,
                   cargar_serie, corte_provincial)
from graficos import mapa, serie_temporal


st.set_page_config(page_title="HidroVigía · Observatorio provincial", layout="wide")
st.html(Path(__file__).with_name("estilo.css"))
st.html("""
<header class="portada">
  <div class="marca"><span class="marca-icono" aria-hidden="true"></span> HidroVigía</div>
  <h1>Observatorio de riesgo provincial</h1>
  <p>Vigilancia epidemiológica de Ecuador · Pronóstico a 2–4 semanas</p>
</header>
""")


def porcentaje(valor):
    return f"{valor:.1%}".replace(".", ",")


def indicador(nivel):
    return f'<span class="nivel nivel-{nivel}">{NIVELES[nivel]}</span>'


def tarjetas(corte, total_provincias):
    cantidades = corte["nivel"].value_counts().to_dict()
    cantidades["sin_alerta"] = total_provincias - len(corte)
    tarjetas_html = "".join(
        f'<div class="resumen-celda nivel-{nivel}"><i aria-hidden="true"></i>'
        f'<span>{("Riesgo " + etiqueta.lower()) if nivel != "sin_alerta" else etiqueta}</span>'
        f'<strong>{cantidades.get(nivel, 0)}</strong></div>'
        for nivel, etiqueta in NIVELES.items()
    )
    st.html(f'<div class="resumen" aria-label="Provincias por nivel de riesgo">{tarjetas_html}</div>')


def ranking(corte, provincias, seleccion):
    filas = []
    registrados = set()
    for puesto, fila in enumerate(corte.itertuples(), start=1):
        registrados.add(fila.provincia_cod)
        nombre = escape(provincias[fila.provincia_cod]["nombre"])
        clase = ' class="fila-activa"' if fila.provincia_cod == seleccion else ""
        filas.append(f'<tr{clase}><td>{puesto:02}</td><th scope="row">{nombre}</th>'
                     f'<td>{indicador(fila.nivel)}</td><td>{porcentaje(fila.probabilidad)}</td></tr>')
    for codigo in sorted(provincias.keys() - registrados, key=lambda c: provincias[c]["nombre"]):
        nombre = escape(provincias[codigo]["nombre"])
        clase = ' class="fila-activa"' if codigo == seleccion else ""
        filas.append(f'<tr{clase}><td>—</td><th scope="row">{nombre}</th>'
                     f'<td>{indicador("sin_alerta")}</td><td>—</td></tr>')
    st.html('<div class="ranking" tabindex="0" role="region" aria-label="Ranking completo de provincias">'
            '<table><thead><tr><th scope="col">Pos.</th><th scope="col">Provincia</th>'
            '<th scope="col">Riesgo</th><th scope="col" aria-label="Probabilidad de brote">Prob.</th></tr></thead>'
            f'<tbody>{"".join(filas)}</tbody></table></div>')


def filtros(alertas, provincias):
    with st.container(key="filtros"):
        opciones = st.columns([1.0, 1.3, 1.2, 1.5])
        enfermedad = opciones[0].selectbox("Enfermedad", tuple(ENFERMEDADES),
                                          format_func=ENFERMEDADES.get, key="enfermedad")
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
        provincia = opciones[3].selectbox("Provincia", sorted(provincias, key=lambda c: provincias[c]["nombre"]),
                                          format_func=lambda c: provincias[c]["nombre"], key="provincia")
    return enfermedad, reproduccion, semana or semanas[0], provincia


def panel_provincias(corte, provincias, provincia):
    tarjetas(corte, len(provincias))
    with st.container(key="observatorio"):
        izquierda, derecha = st.columns([1.55, 1], gap="medium")
        with izquierda.container(border=True, key="panel_mapa"):
            st.subheader("Mapa de riesgo", anchor=False)
            seleccion = corte.loc[corte["provincia_cod"] == provincia]
            nivel = seleccion.iloc[0]["nivel"] if not seleccion.empty else "sin_alerta"
            probabilidad = porcentaje(seleccion.iloc[0]["probabilidad"]) if not seleccion.empty else ""
            nombre = escape(provincias[provincia]["nombre"])
            st.html(f'<div class="seleccion"><strong>{nombre}</strong>{indicador(nivel)}'
                    f'<span>{probabilidad}</span></div>')
            st.plotly_chart(mapa(provincias, corte, provincia), width="stretch", theme=None,
                            config={"displayModeBar": False}, key="mapa_riesgo")
        with derecha.container(border=True, key="panel_ranking"):
            st.subheader("Ranking de alertas", anchor=False)
            st.caption(f"{len(corte)} de {len(provincias)} provincias con alerta · Orden por probabilidad")
            ranking(corte, provincias, provincia)


def panel_serie(provincias, provincia, enfermedad, semana):
    with st.container(border=True, key="panel_serie"):
        titulo, intervalos = st.columns([2.6, 1], vertical_alignment="center")
        titulo.subheader("Casos vs. lluvia", anchor=False)
        titulo.caption(f"{provincias[provincia]['nombre']} · {ENFERMEDADES[enfermedad]}")
        longitud = intervalos.selectbox("Ventana histórica", [26, 52, 104], index=2, key="ventana",
                                       format_func=lambda n: f"Últimas {n} semanas")
        try:
            with st.spinner("Cargando casos y lluvia…", show_time=False):
                serie = cargar_serie(provincia, enfermedad, semana, longitud)
        except ErrorHdfs as error:
            st.warning(f"No se pudo actualizar la serie semanal. {error}")
            return

        informadas = int(serie["casos"].count())
        lluvia = int(serie["lluvia"].count())
        if not informadas and not lluvia:
            st.info("Esta provincia no tiene registros de casos ni de lluvia en el período seleccionado.")
            return
        st.plotly_chart(serie_temporal(serie, ENFERMEDADES[enfermedad]), width="stretch", theme=None,
                        config={"displayModeBar": False}, key="serie_casos_lluvia")
        st.caption(f"Casos verificados en {informadas} de {longitud} semanas · "
                   f"Lluvia disponible en {lluvia} de {longitud}.")


@st.fragment(run_every=15)
def dashboard():
    try:
        if "alertas" in st.session_state:
            alertas = cargar_alertas()
        else:
            with st.spinner("Consultando alertas en HDFS…", show_time=False):
                alertas = cargar_alertas()
            st.session_state["alertas"] = True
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
    st.html(f'<div class="contexto"><span class="contexto-modo">Reproducción histórica</span>'
            f'<strong>Semana {calendario.etiqueta(*semana)}</strong><span>{inicio:%d/%m/%Y}</span>'
            f'<span>{ENFERMEDADES[enfermedad]}</span><span class="contexto-frecuencia">Consulta cada 15 s</span></div>')
    panel_provincias(corte, provincias, provincia)
    panel_serie(provincias, provincia, enfermedad, semana)


dashboard()
