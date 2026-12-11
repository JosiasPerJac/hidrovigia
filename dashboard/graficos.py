"""Mapa provincial y comparación de casos semanales con lluvia observada."""

import plotly.graph_objects as go
from plotly.subplots import make_subplots

from datos import NIVELES


COLORES = {"alto": "#cf5848", "medio": "#e8aa41", "bajo": "#459e91", "sin_alerta": "#b4c4c8"}
TINTA, SUAVE = "#19323d", "#536d76"


def mapa(provincias, corte, seleccion):
    alertas = {f.provincia_cod: f for f in corte.itertuples()}
    figura = go.Figure()
    for codigo, info in provincias.items():
        fila = alertas.get(codigo)
        nivel = fila.nivel if fila is not None else "sin_alerta"
        sub = "2" if codigo == "20" else ""
        destacado = codigo == seleccion
        hover = (f"<b>{info['nombre']}</b><br>Riesgo {NIVELES[nivel].lower()} · {fila.probabilidad:.1%}"
                 if fila is not None else f"<b>{info['nombre']}</b><br>Sin alerta en esta semana")
        figura.add_trace(go.Scatter(
            x=info["x"], y=info["y"], xaxis=f"x{sub}", yaxis=f"y{sub}", name=info["nombre"],
            mode="lines", fill="toself", fillcolor=COLORES[nivel], hoveron="fills", hovertext=hover,
            hoverinfo="text", line=dict(color=TINTA if destacado else "#faffff", width=2.1 if destacado else 1),
            showlegend=False,
        ))
    figura.update_layout(
        height=404, paper_bgcolor="white", plot_bgcolor="#eef6f6", margin=dict(l=8, r=8, t=4, b=3),
        font=dict(family="Arial, sans-serif", color=TINTA), hoverlabel=dict(bgcolor=TINTA, font_color="white"),
        xaxis=dict(domain=[0.34, 1], range=[-81.4, -74.9], visible=False, fixedrange=True),
        yaxis=dict(domain=[0, 1], range=[-5.3, 1.7], visible=False, fixedrange=True, scaleanchor="x", scaleratio=1,
                   constrain="domain"),
        xaxis2=dict(domain=[0.015, 0.355], range=[-92.2, -88.9], visible=False, fixedrange=True, anchor="y2"),
        yaxis2=dict(domain=[0.10, 0.49], range=[-1.65, 1], visible=False, fixedrange=True, anchor="x2",
                    scaleanchor="x2", scaleratio=1, constrain="domain"),
        shapes=[dict(type="rect", xref="paper", yref="paper", x0=0.02, x1=0.355, y0=0.07, y1=0.51,
                     line=dict(color="#c2d6d6", width=1), fillcolor="#f4f9f9", layer="below")],
        annotations=[dict(xref="paper", yref="paper", x=0.045, y=0.476, text="<b>Galápagos</b>", showarrow=False,
                          xanchor="left", font=dict(size=12, color=SUAVE))],
    )
    return figura


def serie_temporal(serie, etiqueta_enfermedad):
    figura = make_subplots(specs=[[{"secondary_y": True}]])
    figura.add_trace(go.Bar(
        x=serie["fecha"], y=serie["lluvia"], customdata=serie["semana"], name="Lluvia acumulada",
        marker_color="#93cdc5", hovertemplate="%{customdata}<br>Lluvia: %{y:.1f} mm<extra></extra>",
    ), secondary_y=True)
    figura.add_trace(go.Scatter(
        x=serie["fecha"], y=serie["casos"], customdata=serie["semana"], name=f"Casos de {etiqueta_enfermedad.lower()}",
        mode="lines+markers", connectgaps=False, line=dict(color="#153f56", width=2.3), marker=dict(size=5),
        hovertemplate="%{customdata}<br>Casos: %{y:.0f}<extra></extra>",
    ), secondary_y=False)
    figura.update_layout(
        height=360, barmode="overlay", paper_bgcolor="white", plot_bgcolor="white", hovermode="x unified",
        margin=dict(t=12, b=36, l=52, r=55), font=dict(family="Arial, sans-serif", color=TINTA),
        legend=dict(orientation="h", x=0, y=1.04, yanchor="bottom", traceorder="reversed"),
    )
    figura.update_xaxes(showgrid=False, tickformat="%m/%Y", color=SUAVE)
    figura.update_yaxes(title_text="Casos", rangemode="tozero", gridcolor="#e4eeee", color=SUAVE, secondary_y=False)
    figura.update_yaxes(title_text="Lluvia (mm)", rangemode="tozero", showgrid=False, color=SUAVE, secondary_y=True)
    return figura
