"""Validación de conteos publicados, sin repartir residuos ni usar semanas futuras."""

import re
import unicodedata
from collections import defaultdict


NOMBRES = ["AZUAY", "BOLIVAR", "CANAR", "CARCHI", "COTOPAXI", "CHIMBORAZO",
           "EL ORO", "ESMERALDAS", "GUAYAS", "IMBABURA", "LOJA", "LOS RIOS",
           "MANABI", "MORONA SANTIAGO", "NAPO", "PASTAZA", "PICHINCHA", "TUNGURAHUA",
           "ZAMORA CHINCHIPE", "GALAPAGOS", "SUCUMBIOS", "ORELLANA",
           "SANTO DOMINGO DE LOS TSACHILAS", "SANTA ELENA"]
PROVINCIAS = {f"{i:02}": n for i,n in enumerate(NOMBRES,1)}


def normalizar(texto):
    texto = "".join(c for c in unicodedata.normalize("NFKD", texto.upper())
                    if not unicodedata.combining(c))
    return " ".join(texto.split())


def provincia_codigo(nombre):
    nombre = normalizar(nombre)
    if nombre in {"SANTO DOMINGO", "STO. DOMINGO"}:
        return "23"
    compacto = re.sub(r"[^A-Z]", "", nombre)
    posibles = [cod for cod, n in PROVINCIAS.items() if re.sub(r"[^A-Z]", "", n) == compacto]
    if not posibles and (nombre.endswith("..") or nombre.endswith("…")) and len(compacto) >= 4:
        posibles = [cod for cod,n in PROVINCIAS.items() if n.replace(" ","").startswith(compacto)]
    if len(posibles) != 1:
        raise ValueError(f"Provincia desconocida o ambigua: {nombre}")
    return posibles[0]


def identificar_periodo(cabecera):
    texto = normalizar(cabecera).replace(" ", "").replace("–","-").replace("—","-")
    semana = r"SE\)?[-:]?(?:0?1(?:-|A(?:SE)?))?(\d{1,2})"
    periodos = set()
    for patron in [semana+r"(?:/|,?ECUADOR(?:ANO)?|/ECUADOR(?:ANO)?|DEL(?:ANO)?|-)(20\d{2})"]:
        for sem,anio in re.findall(patron,texto):
            periodos.add((int(anio),int(sem)))
    for anio,sem in re.findall(r"ECUADOR[:,-]?(?:ANO)?(20\d{2})[,:/-]?"+semana,texto):
        periodos.add((int(anio),int(sem)))
    if len(periodos) != 1:
        raise ValueError(f"Periodo no verificable en cabecera: {sorted(periodos)}")
    anio, sem = next(iter(periodos))
    if not 2020 <= anio <= 2026 or not 1 <= sem <= 53:
        raise ValueError("Periodo fuera del alcance 2020–2026")
    return anio,sem


def _entero(valor):
    if valor is not None and (isinstance(valor,bool) or not isinstance(valor,int) or valor < 0):
        raise ValueError(f"Se esperaba un conteo entero no negativo: {valor!r}")
    return valor


def validar_conteos(filas, nacional):
    nacional = {k:_entero(nacional.get(k)) for k in ("previo","semanal","total")}
    if nacional["total"] is None:
        raise ValueError("Falta el total nacional de la tabla")
    if all(nacional[k] is not None for k in nacional) and nacional["previo"]+nacional["semanal"]!=nacional["total"]:
        raise ValueError("Los controles nacionales no cumplen previo + semana = total")
    porcod = {}
    for fila in filas:
        cod = provincia_codigo(fila["provincia"])
        if cod in porcod:
            raise ValueError(f"Provincia repetida: {cod}")
        valores = {k:_entero(fila.get(k)) for k in ("previo","semanal","total")}
        if valores["total"] is None and valores["previo"] is not None and valores["semanal"] is not None:
            valores["total"] = valores["previo"]+valores["semanal"]
        if valores["semanal"] is None and valores["previo"] is not None and valores["total"] is not None:
            valores["semanal"] = valores["total"]-valores["previo"]
            _entero(valores["semanal"])
        if all(valores[k] is not None for k in valores) and valores["previo"]+valores["semanal"]!=valores["total"]:
            raise ValueError(f"La fila de {cod} no cumple previo + semana = total")
        porcod[cod] = {**valores,"provincia_omitida":False}
    for cod in PROVINCIAS:
        porcod.setdefault(cod,dict(previo=None,semanal=None,total=None,provincia_omitida=True))
    for campo in ("total","previo","semanal"):
        control = nacional[campo]
        if control is None:
            continue
        conocidos = sum(f[campo] for f in porcod.values() if f[campo] is not None)
        if conocidos != control:
            raise ValueError(f"La suma provincial {campo} ({conocidos}) no coincide con nacional ({control})")
        # Con conteos no negativos y residuo nacional cero, las celdas no
        # representadas valen cero. Un residuo positivo nunca se distribuye.
        for fila in porcod.values():
            if fila[campo] is None:
                fila[campo] = 0
    resultado = []
    for cod in sorted(porcod):
        fila = porcod[cod]
        for campo in ('previo','semanal'):
            if fila[campo] is not None and fila[campo]>fila['total']:
                raise ValueError(f"La fila de {cod} tiene {campo} mayor que su acumulado")
        if all(fila[k] is not None for k in ('previo','semanal','total')) and fila['previo']+fila['semanal']!=fila['total']:
            raise ValueError(f"La fila deducida de {cod} no cumple previo + semana = total")
        semanal = fila["semanal"]
        resultado.append({"provincia_cod":cod,"provincia":PROVINCIAS[cod],
                          "casos_acumulados":fila["total"],"casos_semana":semanal,
                          "provincia_omitida":fila["provincia_omitida"],
                          "metodo":"tabla_publicada" if semanal is not None else None})
    return resultado


def semanalizar(observaciones):
    grupos = defaultdict(list)
    for fila in observaciones:
        grupos[(fila["enfermedad"],fila["provincia_cod"],fila["anio"])].append(dict(fila))
    salida = []
    for grupo in grupos.values():
        anterior = None
        for fila in sorted(grupo,key=lambda f:f["semana_epi"]):
            if fila["casos_semana"] is not None:
                fila["estado"] = "ok"
            elif fila["semana_epi"] == 1:
                fila["casos_semana"] = fila["casos_acumulados"]
                fila["metodo"] = "acumulado_semana1"
                fila["estado"] = "ok"
            elif anterior and anterior["semana_epi"] == fila["semana_epi"]-1:
                diferencia = fila["casos_acumulados"]-anterior["casos_acumulados"]
                fila["estado"] = "ok" if diferencia >= 0 else "revision_negativa"
                if diferencia >= 0:
                    fila["casos_semana"] = diferencia
                    fila["metodo"] = "diferencia_entre_reportes"
            elif fila['casos_acumulados']==0 and (anterior is None or anterior['casos_acumulados']==0):
                fila['casos_semana']=0
                fila['metodo']='acumulado_cero'
                fila['estado']='ok'
            else:
                fila["estado"] = "sin_base_consecutiva"
            anterior = fila
            salida.append(fila)
    return sorted(salida,key=lambda f:(f["enfermedad"],f["provincia_cod"],f["anio"],f["semana_epi"]))
