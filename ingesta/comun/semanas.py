"""Agregación diaria a semana epidemiológica CDC (domingo a sábado)."""

from datetime import date, timedelta

from epiweeks import Week


OPERACIONES = {"suma", "media"}


def dias(inicio, fin):
    if fin < inicio:
        raise ValueError("El periodo termina antes de empezar")
    return [inicio + timedelta(days=n) for n in range((fin - inicio).days + 1)]


def semana(fecha):
    epi = Week.fromdate(fecha, system="cdc")
    return epi.year, epi.week


def semanas_del_periodo(inicio, fin):
    """Semanas CDC que tocan el periodo, con sus siete fechas."""
    vistas = []
    epi = Week.fromdate(inicio, system="cdc")
    while epi.startdate() <= fin:
        vistas.append(epi)
        epi = epi + 1
    return vistas


def agregar(diarios, variables, inicio, fin):
    """Agrega por provincia y semana; solo las semanas con siete días válidos tienen valor.

    `diarios` es {provincia_cod: {fecha: {variable: valor o None}}}. Un día es válido si
    pertenece al periodo y tiene valor en todas las variables.
    """
    if not variables or set(variables.values()) - OPERACIONES:
        raise ValueError("Operación de agregación no admitida")
    filas = []
    for cod in sorted(diarios):
        serie = diarios[cod]
        for epi in semanas_del_periodo(inicio, fin):
            fechas = list(epi.iterdates())
            validos = [f for f in fechas if inicio <= f <= fin and f in serie
                       and all(serie[f].get(v) is not None for v in variables)]
            fila = {"provincia_cod": cod, "anio": epi.year, "semana_epi": epi.week,
                    "fecha_inicio": fechas[0].isoformat(), "fecha_fin": fechas[-1].isoformat(),
                    "dias_con_dato": len(validos),
                    "estado": "completa" if len(validos) == 7 else "incompleta"}
            for variable, operacion in variables.items():
                if len(validos) != 7:
                    fila[variable] = None
                    continue
                valores = [serie[f][variable] for f in validos]
                fila[variable] = sum(valores) if operacion == "suma" else sum(valores) / 7
            filas.append(fila)
    return filas


def ultima_semana_completa(fin):
    """Última semana CDC cuyo sábado no supera la fecha de corte."""
    epi = Week.fromdate(fin, system="cdc")
    if epi.enddate() > fin:
        epi = epi - 1
    return epi.year, epi.week


def fecha(texto):
    return date.fromisoformat(texto)
