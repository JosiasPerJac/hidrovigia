"""Calendario de semanas epidemiológicas CDC (domingo a sábado) sin dependencias externas.

La semana 1 es la primera semana de domingo a sábado con al menos cuatro días del año,
es decir, la que contiene el 4 de enero. Se contrasta con la librería epiweeks en las pruebas.
"""

from datetime import date, timedelta

EPOCA = date(1970, 1, 4)  # domingo de referencia para el índice absoluto de semanas


def inicio_anio(anio):
    cuatro_enero = date(anio, 1, 4)
    return cuatro_enero - timedelta(days=(cuatro_enero.weekday() + 1) % 7)


def semanas_del_anio(anio):
    return (inicio_anio(anio + 1) - inicio_anio(anio)).days // 7


def inicio_semana(anio, semana):
    if not 1 <= semana <= semanas_del_anio(anio):
        raise ValueError(f"La semana {anio}-SE{semana:02d} no existe en el calendario CDC")
    return inicio_anio(anio) + timedelta(weeks=semana - 1)


def semana_de(dia):
    anio = dia.year
    if dia < inicio_anio(anio):
        anio -= 1
    elif dia >= inicio_anio(anio + 1):
        anio += 1
    return anio, (dia - inicio_anio(anio)).days // 7 + 1


def indice(anio, semana):
    return (inicio_semana(anio, semana) - EPOCA).days // 7


def desplazar(semana, n):
    return semana_de(inicio_semana(*semana) + timedelta(weeks=n))


def rango(desde, hasta):
    """Semanas consecutivas de `desde` a `hasta`, ambas incluidas, con fechas e índice absoluto."""
    primero, ultimo = indice(*desde), indice(*hasta)
    if ultimo < primero:
        raise ValueError(f"Rango vacío: {desde} es posterior a {hasta}")
    semanas = []
    for n in range(primero, ultimo + 1):
        inicio = EPOCA + timedelta(weeks=n)
        anio, semana = semana_de(inicio)
        semanas.append({"anio": anio, "semana_epi": semana, "indice": n,
                        "fecha_inicio": inicio, "fecha_fin": inicio + timedelta(days=6)})
    return semanas


def etiqueta(anio, semana):
    return f"{anio}-SE{semana:02d}"


def leer_etiqueta(texto):
    """Convierte «2026-SE43» o «2026-43» en (2026, 43) y valida que la semana exista."""
    anio, _, semana = texto.upper().replace("SE", "").partition("-")
    resultado = int(anio), int(semana)
    inicio_semana(*resultado)
    return resultado
