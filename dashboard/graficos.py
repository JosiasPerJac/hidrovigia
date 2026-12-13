"""Mapa provincial y comparación de casos semanales con lluvia observada."""

import plotly.graph_objects as go
from plotly.subplots import make_subplots

from datos import NIVELES


COLORES = {"alto": "#f38477", "medio": "#f4c577", "bajo": "#5bc8b1", "sin_alerta": "#405868"}
TINTA = "#ecf7f7"
SUAVE = "#a5c0c8"
CUADRICULA = "#233f4b"
AGUA = "#0a1e29"


def mapa(provincias, corte, seleccion):
    alertas = {f.provincia_cod: f for f in corte.itertuples()}
    figura = go.Figure()
    # La selección se dibuja al final para que su borde destaque sobre el de sus vecinas.
    for codigo in sorted(provincias, key=lambda c: c == seleccion):
        info = provincias[codigo]
        fila = alertas.get(codigo)
        nivel = fila.nivel if fila is not None else "sin_alerta"
        sub = "2" if codigo == "20" else ""
        destacado = codigo == seleccion
        if fila is None:
            hover = f"<b>{info['nombre']}</b><br>Sin alerta en esta semana"
        else:
            probabilidad = f"{fila.probabilidad:.1%}".replace(".", ",")
            hover = f"<b>{info['nombre']}</b><br>Riesgo {NIVELES[nivel].lower()} · {probabilidad}"
        figura.add_trace(go.Scatter(
            x=info["x"], y=info["y"], xaxis=f"x{sub}", yaxis=f"y{sub}", name=info["nombre"],
            mode="lines", fill="toself", fillcolor=COLORES[nivel], hoveron="fills", hovertext=hover,
            hoverinfo="text", line=dict(color=TINTA if destacado else AGUA, width=2.5 if destacado else 1),
            showlegend=False,
        ))

    ejes = dict(fixedrange=True, showgrid=True, gridcolor=CUADRICULA, dtick=1, zeroline=False,
                showticklabels=False, ticks="", constrain="domain")
    figura.update_layout(
        height=400, paper_bgcolor=AGUA, plot_bgcolor=AGUA, margin=dict(l=0, r=0, t=6, b=6),
        font=dict(family="Arial, sans-serif", color=TINTA), hoverlabel=dict(bgcolor="#193b49", font_color=TINTA),
        xaxis=dict(**ejes, domain=[0.305, 0.99], range=[-81.35, -74.9]),
        yaxis=dict(**ejes, range=[-5.2, 1.6], scaleanchor="x", scaleratio=1),
        xaxis2=dict(**ejes, domain=[0.03, 0.31], range=[-92.15, -88.9], anchor="y2"),
        yaxis2=dict(**ejes, domain=[0.12, 0.41], range=[-1.66, 0.95], anchor="x2",
                    scaleanchor="x2", scaleratio=1),
        shapes=[dict(type="rect", xref="paper", yref="paper", x0=0.02, x1=0.32, y0=0.09, y1=0.45,
                     line=dict(color="#3c6170", width=1), fillcolor="#102b38", layer="below")],
        annotations=[dict(xref="paper", yref="paper", x=0.038, y=0.42, text="<b>Galápagos</b>", showarrow=False,
                          xanchor="left", font=dict(size=11, color=SUAVE))],
    )
    return figura


def serie_temporal(serie, etiqueta_enfermedad):
    figura = make_subplots(specs=[[{"secondary_y": True}]])
    figura.add_trace(go.Bar(
        x=serie["fecha"], y=serie["lluvia"], customdata=serie["semana"], name="Lluvia acumulada",
        marker_color="#52b9b1", opacity=0.72, hovertemplate="%{customdata}<br>Lluvia: %{y:.1f} mm<extra></extra>",
    ), secondary_y=True)
    figura.add_trace(go.Scatter(
        x=serie["fecha"], y=serie["casos"], customdata=serie["semana"], name=f"Casos de {etiqueta_enfermedad.lower()}",
        mode="lines+markers", connectgaps=False, line=dict(color="#ffcf8d", width=2.3), marker=dict(size=5), zorder=2,
        hovertemplate="%{customdata}<br>Casos: %{y:.0f}<extra></extra>",
    ), secondary_y=False)
    figura.update_layout(
        height=337, barmode="overlay", paper_bgcolor=AGUA, plot_bgcolor=AGUA, hovermode="x unified",
        margin=dict(t=64, b=35, l=48, r=52), font=dict(family="Arial, sans-serif", color=TINTA),
        legend=dict(orientation="h", x=0, y=1.20, yanchor="top", traceorder="reversed"),
        hoverlabel=dict(bgcolor="#193b49", font_color=TINTA),
    )
    figura.update_xaxes(showgrid=False, tickformat="%m/%Y", nticks=6, color=SUAVE)
    figura.update_yaxes(title_text="Casos", rangemode="tozero", gridcolor=CUADRICULA, color=SUAVE, secondary_y=False)
    figura.update_yaxes(title_text="Lluvia (mm)", rangemode="tozero", showgrid=False, color=SUAVE, secondary_y=True)
    return figura
