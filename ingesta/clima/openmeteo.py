"""Temperatura y humedad ERA5 de Open-Meteo por celda, agregadas por provincia y semana.

Subcomandos:
  descargar  descarga reanudable por lotes de celdas, dentro de la cuota gratuita
  procesar   valida las respuestas y genera las tablas diaria y semanal y el control
  cargar     carga en /raw/clima y relee cada archivo desde HDFS
"""

import argparse
import http.client
import json
import math
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from importlib.metadata import version
from pathlib import Path

from filelock import FileLock, Timeout as BloqueoOcupado

from ingesta.comun import hdfs
from ingesta.comun.archivos import (ahora, decimal, escribir_bytes, escribir_csv, guardar_json,
                                    huella, leer_json, sha256)
from ingesta.comun.malla import (Malla, cargar_provincias, fijar_pesos, leer_pesos, media_ponderada,
                                 pesos_area)
from ingesta.comun.semanas import agregar, dias, ultima_semana_completa


RAIZ = Path(__file__).resolve().parents[2]
API = "https://archive-api.open-meteo.com/v1/archive"
DOCUMENTACION = "https://open-meteo.com/en/docs/historical-weather-api"
MODELO = "era5"
# Variable de la API: (columna, unidad, mínimo y máximo plausibles para una media diaria).
VARIABLES = {
    "temperature_2m_mean": ("temp_media", "°C", -15.0, 40.0),
    "relative_humidity_2m_mean": ("humedad_media", "%", 0.0, 100.0),
}
ZONAS_HORARIAS = {"continente": "America/Guayaquil", "galapagos": "Pacific/Galapagos"}
INICIO = date(2019, 12, 29)  # domingo de inicio de 2020-SE1
MALLA = Malla(oeste=-180.125, norte=90.125, paso=0.25, columnas=1440, filas=721)
LOTE = 10
# Límites propios por debajo de los publicados (600/min, 5000/h, 10 000/día).
LIMITE_MINUTO = 500.0
LIMITE_HORA = 4500.0
LIMITE_DIA = 9000.0
AGENTE = "hidrovigia-academico/1.0 (uso no comercial)"
REINTENTOS = (30, 60, 120)
CODIGO_PENDIENTE = 3


class CuotaAgotada(Exception):
    """La cuota diaria propia o del servicio impide seguir hoy; la descarga es reanudable."""


def id_celda(lat, lon):
    return f"{lat:.2f}_{lon:.2f}"


def coste_estimado(celdas, inicio, fin):
    """Coste por ubicación observado en la API: días × variables / 140, mínimo 1."""
    unidades = ((fin - inicio).days + 1) * len(VARIABLES) / 140
    return celdas * max(1.0, unidades)


def celdas_unicas(pesos):
    """Una entrada por celda; una celda no puede pertenecer a dos zonas horarias."""
    celdas = {}
    for fila in pesos:
        clave = id_celda(fila["lat"], fila["lon"])
        actual = celdas.setdefault(clave, {"id": clave, "lat": fila["lat"], "lon": fila["lon"],
                                           "zona": fila["zona"]})
        if actual["zona"] != fila["zona"]:
            raise ValueError(f"La celda {clave} pertenece a dos zonas horarias")
    return sorted(celdas.values(), key=lambda c: (c["zona"], -c["lat"], c["lon"]))


def lotes(celdas, tamano=LOTE):
    """Lotes deterministas de celdas de una misma zona horaria."""
    salida = []
    for zona in sorted(ZONAS_HORARIAS):
        grupo = [c for c in celdas if c["zona"] == zona]
        for i in range(0, len(grupo), tamano):
            numero = f"{len(salida) + 1:03}"
            salida.append({"lote": numero, "zona": zona, "celdas": grupo[i:i + tamano]})
    return salida


def url_consulta(celdas, zona, inicio, fin):
    parametros = {
        "latitude": ",".join(f"{c['lat']:.2f}" for c in celdas),
        "longitude": ",".join(f"{c['lon']:.2f}" for c in celdas),
        "start_date": inicio.isoformat(),
        "end_date": fin.isoformat(),
        "daily": ",".join(VARIABLES),
        "models": MODELO,
        "timezone": ZONAS_HORARIAS[zona],
        # nan desactiva el reescalado por altitud: se usa el valor medio de la celda.
        "elevation": ",".join("nan" for _ in celdas),
    }
    return API + "?" + urllib.parse.urlencode(parametros, safe=",")


def espera_necesaria(eventos, instante, coste):
    """Segundos a esperar por las ventanas de minuto y hora; CuotaAgotada si es el día UTC."""
    hoy = instante.date()
    usado_hoy = sum(c for t, c in eventos if t.date() == hoy)
    if usado_hoy + coste > LIMITE_DIA:
        raise CuotaAgotada(f"Cuota diaria propia alcanzada ({usado_hoy:.0f} de {LIMITE_DIA:.0f}); "
                           "repetir después de las 00:00 UTC")
    espera = 0.0
    for ventana, limite in ((60, LIMITE_MINUTO), (3600, LIMITE_HORA)):
        recientes = sorted((t, c) for t, c in eventos if (instante - t).total_seconds() < ventana)
        usado = sum(c for _, c in recientes)
        for t, c in recientes:
            if usado + coste <= limite:
                break
            usado -= c
            espera = max(espera, ventana - (instante - t).total_seconds() + 1)
    return espera


def descargar_url(url, abrir=urllib.request.urlopen, dormir=time.sleep, al_intentar=None):
    """Devuelve (bytes, coste informado). Un 429 detiene la ejecución sin registrar el lote.

    `al_intentar` se llama antes de cada intento, para contar en la cuota también los fallidos.
    """
    peticion = urllib.request.Request(url, headers={"User-Agent": AGENTE})
    for intento, pausa in enumerate((*REINTENTOS, None)):
        if al_intentar:
            al_intentar()
        try:
            with abrir(peticion, timeout=180) as respuesta:
                contenido = respuesta.read()
                coste = respuesta.headers.get("X-RateLimit-Cost")
                return contenido, float(coste) if coste else None
        except urllib.error.HTTPError as error:
            if error.code == 429:
                motivo = error.read().decode("utf-8", errors="replace")[:300]
                raise CuotaAgotada(f"Open-Meteo rechazó por cuota (HTTP 429): {motivo}") from error
            if error.code < 500 or pausa is None:
                cuerpo = error.read().decode("utf-8", errors="replace")[:300]
                raise ValueError(f"Open-Meteo devolvió HTTP {error.code}: {cuerpo}") from error
        except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.HTTPException) as error:
            if pausa is None:
                raise ValueError(f"Sin respuesta de Open-Meteo: {error!r}") from error
        print(f"Reintento {intento + 1} en {pausa} s", flush=True)
        dormir(pausa)
    raise AssertionError("inalcanzable")


def validar_respuesta(contenido, celdas, zona, inicio, fin):
    """Comprueba coordenadas, zona horaria, unidades, fechas y valores de cada celda."""
    datos = json.loads(contenido)
    if isinstance(datos, dict):
        if datos.get("error"):
            raise ValueError(f"Open-Meteo informó un error: {datos.get('reason')}")
        datos = [datos]
    if not isinstance(datos, list) or len(datos) != len(celdas):
        raise ValueError("La respuesta no tiene una serie por celda solicitada")
    fechas = [d.isoformat() for d in dias(inicio, fin)]
    series = {}
    for celda, serie in zip(celdas, datos):
        if (abs(serie.get("latitude", math.inf) - celda["lat"]) > 0.01
                or abs(serie.get("longitude", math.inf) - celda["lon"]) > 0.01):
            raise ValueError(f"La API devolvió otra celda para {celda['id']}: "
                             f"{serie.get('latitude')}, {serie.get('longitude')}")
        if serie.get("timezone") != ZONAS_HORARIAS[zona]:
            raise ValueError(f"Zona horaria inesperada en {celda['id']}: {serie.get('timezone')}")
        diario = serie.get("daily", {})
        if diario.get("time") != fechas:
            raise ValueError(f"Las fechas de {celda['id']} no cubren exactamente {inicio}..{fin}")
        series[celda["id"]] = {}
        for variable, (_, unidad, minimo, maximo) in VARIABLES.items():
            if serie.get("daily_units", {}).get(variable) != unidad:
                raise ValueError(f"Unidad inesperada de {variable} en {celda['id']}")
            valores = diario.get(variable)
            if not isinstance(valores, list) or len(valores) != len(fechas):
                raise ValueError(f"Serie incompleta de {variable} en {celda['id']}")
            for dia, valor in zip(fechas, valores):
                if (not isinstance(valor, (int, float)) or isinstance(valor, bool)
                        or not math.isfinite(valor) or not minimo <= valor <= maximo):
                    raise ValueError(f"Valor ausente o fuera de rango: {variable} {celda['id']} {dia}: {valor!r}")
            series[celda["id"]][variable] = [float(v) for v in valores]
    return series


def ultimo_dia_disponible(celda, hoy, abrir=urllib.request.urlopen, al_intentar=None):
    """Consulta una celda en las últimas semanas y devuelve el último día con ambas variables."""
    inicio = hoy - timedelta(days=28)
    contenido, _ = descargar_url(url_consulta([celda], celda["zona"], inicio, hoy), abrir=abrir,
                                 al_intentar=al_intentar)
    serie = json.loads(contenido)
    diario = serie["daily"]
    ultimo = None
    for i, dia in enumerate(diario["time"]):
        if all(diario[v][i] is not None for v in VARIABLES):
            ultimo = date.fromisoformat(dia)
    if ultimo is None:
        raise ValueError("Open-Meteo no devolvió datos ERA5 recientes")
    return ultimo


def preparar_pesos(directorio, esperado=None):
    provincias = cargar_provincias(RAIZ / "data/geo/limites_provincias.geojson",
                                   RAIZ / "data/geo/catalogo_provincias.csv")
    return fijar_pesos(directorio / "celdas_era5.csv", pesos_area(provincias, MALLA), esperado)


def _eventos(registro):
    """Consumo de cuota: cada petición enviada, válida o no, con su coste."""
    return [(datetime.fromisoformat(p["utc"]), p["coste"]) for p in registro["peticiones"]]


def _lote_valido(directorio, lote):
    archivo = directorio / lote["archivo"]
    return archivo.is_file() and not archivo.is_symlink() and huella(archivo) == {
        "bytes": lote["bytes"], "sha256": lote["sha256"]}


def _descargar(directorio, fin=None, abrir=urllib.request.urlopen, dormir=time.sleep,
               reloj=lambda: datetime.now(timezone.utc)):
    ruta_registro = directorio / "solicitudes.json"
    registro = leer_json(ruta_registro) if ruta_registro.exists() else None
    pesos, huella_celdas = preparar_pesos(directorio, registro["parametros"]["celdas_sha256"] if registro else None)
    celdas = celdas_unicas(pesos)
    if registro:
        parametros = registro["parametros"]
        if fin and fin.isoformat() != parametros["fin"]:
            raise ValueError(f"La descarga en curso usa el corte {parametros['fin']}; "
                             "use otro directorio para un corte distinto")
        # Registros anteriores al conteo por petición: cada lote cuenta como una petición.
        registro.setdefault("peticiones", [{"utc": l["descargado_utc"], "coste": l["coste"], "lote": n}
                                           for n, l in registro["lotes"].items()])
    else:
        sondeo, peticiones = None, []
        if fin is None:
            # El corte es el último día con datos en ambas zonas horarias.
            por_zona = {}
            for zona in sorted(ZONAS_HORARIAS):
                celda = next(c for c in celdas if c["zona"] == zona)
                por_zona[zona] = ultimo_dia_disponible(
                    celda, reloj().date(), abrir=abrir,
                    al_intentar=lambda z=zona: peticiones.append(
                        {"utc": reloj().isoformat(timespec="seconds"), "coste": 1.0, "sondeo": z}))
            fin = min(por_zona.values())
            sondeo = {"consultado_utc": reloj().isoformat(timespec="seconds"),
                      "ultimo_dia_con_datos": fin.isoformat(),
                      "por_zona": {z: d.isoformat() for z, d in por_zona.items()}}
        registro = {"parametros": {"api": API, "modelo": MODELO, "variables": list(VARIABLES),
                                   "zonas_horarias": ZONAS_HORARIAS, "elevacion": "nan",
                                   "inicio": INICIO.isoformat(), "fin": fin.isoformat(),
                                   "celdas": len(celdas), "celdas_sha256": huella_celdas,
                                   "lote": LOTE, "sondeo": sondeo},
                    "lotes": {}, "peticiones": peticiones}
        guardar_json(ruta_registro, registro)
    inicio = date.fromisoformat(registro["parametros"]["inicio"])
    fin = date.fromisoformat(registro["parametros"]["fin"])
    previstos = lotes(celdas)
    pendientes = [l for l in previstos
                  if l["lote"] not in registro["lotes"] or not _lote_valido(directorio, registro["lotes"][l["lote"]])]
    print(f"Open-Meteo {MODELO}: {len(celdas)} celdas, {len(previstos)} lotes, "
          f"{len(pendientes)} pendientes; periodo {inicio}..{fin}", flush=True)
    for lote in pendientes:
        coste = coste_estimado(len(lote["celdas"]), inicio, fin)
        espera = espera_necesaria(_eventos(registro), reloj(), coste)
        if espera > 0:
            print(f"Esperando {espera:.0f} s por la cuota de Open-Meteo", flush=True)
            dormir(espera)
        url = url_consulta(lote["celdas"], lote["zona"], inicio, fin)

        def anotar(numero=lote["lote"], coste=coste):
            # Se registra antes de enviar: una respuesta rechazada también consume cuota.
            registro["peticiones"].append({"utc": reloj().isoformat(timespec="seconds"), "coste": coste,
                                           "lote": numero})
            guardar_json(ruta_registro, registro)
        contenido, informado = descargar_url(url, abrir=abrir, dormir=dormir, al_intentar=anotar)
        if informado is not None:
            registro["peticiones"][-1]["coste"] = informado
        validar_respuesta(contenido, lote["celdas"], lote["zona"], inicio, fin)
        archivo = f"respuestas/lote_{lote['lote']}.json"
        escribir_bytes(directorio / archivo, contenido)
        registro["lotes"][lote["lote"]] = {
            "archivo": archivo, "zona": lote["zona"], "celdas": [c["id"] for c in lote["celdas"]],
            "url": url, "descargado_utc": reloj().isoformat(timespec="seconds"),
            "coste": informado if informado is not None else coste,
            "bytes": len(contenido), "sha256": huella(directorio / archivo)["sha256"]}
        guardar_json(ruta_registro, registro)
        print(f"Lote {lote['lote']} ({lote['zona']}, {len(lote['celdas'])} celdas) guardado", flush=True)
    print("Descarga completa", flush=True)
    return registro


def _cargar_series(directorio, registro, celdas):
    inicio = date.fromisoformat(registro["parametros"]["inicio"])
    fin = date.fromisoformat(registro["parametros"]["fin"])
    series = {}
    for lote in lotes(celdas):
        datos = registro["lotes"].get(lote["lote"])
        if datos is None or not _lote_valido(directorio, datos):
            raise ValueError(f"Falta o cambió el lote {lote['lote']}: completar la descarga")
        if datos["celdas"] != [c["id"] for c in lote["celdas"]]:
            raise ValueError(f"El lote {lote['lote']} no corresponde a las celdas previstas")
        contenido = (directorio / datos["archivo"]).read_bytes()
        series.update(validar_respuesta(contenido, lote["celdas"], lote["zona"], inicio, fin))
    return inicio, fin, series


def promedios_provinciales(pesos, series, fechas):
    """Media diaria ponderada por área de las celdas de cada provincia."""
    por_provincia = defaultdict(list)
    for fila in pesos:
        por_provincia[fila["provincia_cod"]].append(fila)
    diarios = {}
    for cod, filas in por_provincia.items():
        areas = [f["area_km2"] for f in filas]
        ids = [id_celda(f["lat"], f["lon"]) for f in filas]
        diarios[cod] = {}
        for i, dia in enumerate(fechas):
            valores = {}
            for variable, (columna, *_) in VARIABLES.items():
                media, fraccion = media_ponderada(areas, [series[c][variable][i] for c in ids])
                if fraccion != 1.0:
                    raise ValueError(f"Faltan celdas de {cod} el {dia}")
                valores[columna] = media
            diarios[cod][dia] = valores
    return diarios


def _procesar(directorio):
    registro = leer_json(directorio / "solicitudes.json")
    ruta_pesos = directorio / "celdas_era5.csv"
    if sha256(ruta_pesos) != registro["parametros"]["celdas_sha256"]:
        raise ValueError("celdas_era5.csv no corresponde a la descarga registrada")
    pesos = leer_pesos(ruta_pesos)
    celdas = celdas_unicas(pesos)
    inicio, fin, series = _cargar_series(directorio, registro, celdas)
    fechas = dias(inicio, fin)
    diarios = promedios_provinciales(pesos, series, fechas)
    nombres = {f["provincia_cod"]: f["provincia"] for f in pesos}
    columnas = [c for c, *_ in VARIABLES.values()]
    filas_diarias = [{"provincia_cod": cod, "provincia": nombres[cod], "fecha": dia.isoformat(),
                      **{c: decimal(diarios[cod][dia][c]) for c in columnas}}
                     for cod in sorted(diarios) for dia in fechas]
    escribir_csv(directorio / "clima_diario.csv", ["provincia_cod", "provincia", "fecha", *columnas],
                 filas_diarias)
    semanales = agregar(diarios, {c: "media" for c in columnas}, inicio, fin)
    filas_semanales = [{**f, "provincia": nombres[f["provincia_cod"]],
                        **{c: decimal(f[c]) for c in columnas}} for f in semanales]
    escribir_csv(directorio / "clima_semanal.csv",
                 ["provincia_cod", "provincia", "anio", "semana_epi", "fecha_inicio", "fecha_fin",
                  "dias_con_dato", "estado", *columnas], filas_semanales)
    archivos = ["celdas_era5.csv", "solicitudes.json",
                *sorted(l["archivo"] for l in registro["lotes"].values()),
                "clima_diario.csv", "clima_semanal.csv"]
    anio, semana = ultima_semana_completa(fin)
    area = defaultdict(float)
    for fila in pesos:
        area[fila["provincia_cod"]] += fila["area_km2"]
    marcas = sorted(datetime.fromisoformat(l["descargado_utc"]) for l in registro["lotes"].values())
    control = {
        "generado_utc": ahora(),
        "fuente": {"nombre": "Open-Meteo Historical Weather API", "api": API,
                   "documentacion": DOCUMENTACION, "modelo": MODELO,
                   "atribucion": "Open-Meteo.com (CC BY 4.0); ERA5, Copernicus Climate Change Service",
                   "variables": {v: {"columna": c, "unidad": u} for v, (c, u, *_) in VARIABLES.items()},
                   "elevacion": "nan: valor medio de la celda ERA5, sin reescalado por altitud",
                   "nota": "Los meses más recientes pueden proceder de ERA5T, la versión preliminar de ERA5"},
        "periodo": {"inicio": inicio.isoformat(), "fin": fin.isoformat(),
                    "ultima_semana_completa": {"anio": anio, "semana_epi": semana},
                    "dia": "día civil local", "zonas_horarias": ZONAS_HORARIAS},
        "malla": {"paso_grados": MALLA.paso, "centros": "múltiplos de 0,25°", "celdas": len(celdas),
                  "filas_pesos": len(pesos), "ponderacion": "área geodésica WGS84 de la intersección celda-provincia",
                  "area_km2_por_provincia": {c: round(a, 6) for c, a in sorted(area.items())}},
        "descarga": {"lotes": len(registro["lotes"]),
                     "coste_total": round(sum(l["coste"] for l in registro["lotes"].values()), 3),
                     "primer_lote_utc": marcas[0].isoformat(), "ultimo_lote_utc": marcas[-1].isoformat(),
                     "peticiones": len(registro.get("peticiones", [])),
                     "coste_peticiones": round(sum(p["coste"] for p in registro.get("peticiones", [])), 3),
                     "sondeo_corte": registro["parametros"].get("sondeo")},
        "controles": {"provincias": len(diarios), "dias": len(fechas), "filas_diarias": len(filas_diarias),
                      "semanas_completas": sum(f["estado"] == "completa" for f in semanales),
                      "semanas_incompletas": sum(f["estado"] == "incompleta" for f in semanales),
                      "valores_ausentes_diarios": 0},
        "dependencias": {p: version(p) for p in ("numpy", "shapely", "pyproj", "epiweeks", "filelock")},
        "archivos": {ruta: huella(directorio / ruta) for ruta in archivos},
    }
    guardar_json(directorio / "control.json", control)
    print(f"Clima procesado: {len(filas_diarias)} filas diarias, {len(filas_semanales)} semanales; "
          f"última semana completa {anio}-SE{semana:02}", flush=True)
    return control


def validar_control(directorio):
    control = leer_json(directorio / "control.json")
    for ruta, esperada in control["archivos"].items():
        if huella(directorio / ruta) != esperada:
            raise ValueError(f"{ruta} cambió después de procesar; repetir el procesamiento")
    return control


def _cargar(directorio):
    control = validar_control(directorio)
    return hdfs.cargar(directorio, [*control["archivos"], "control.json"], "control.json", "/raw/clima")


def ejecutar(accion, directorio, **opciones):
    directorio = Path(directorio).resolve()
    directorio.mkdir(parents=True, exist_ok=True)
    with FileLock(directorio / ".descarga.lock", timeout=0):
        return {"descargar": _descargar, "procesar": _procesar, "cargar": _cargar}[accion](
            directorio, **opciones)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("accion", choices=["descargar", "procesar", "cargar"])
    parser.add_argument("--directorio", type=Path, default=RAIZ / "data/clima")
    parser.add_argument("--fin", type=date.fromisoformat,
                        help="Último día a descargar (AAAA-MM-DD); por defecto, el último disponible")
    args = parser.parse_args(argv)
    opciones = {"fin": args.fin} if args.accion == "descargar" else {}
    if args.fin and args.accion != "descargar":
        parser.error("--fin solo se usa con descargar")
    try:
        ejecutar(args.accion, args.directorio, **opciones)
    except CuotaAgotada as aviso:
        print(f"Pendiente: {aviso}. La descarga se reanuda repitiendo el comando.", file=sys.stderr)
        return CODIGO_PENDIENTE
    except (OSError, ValueError, KeyError, json.JSONDecodeError, BloqueoOcupado) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
