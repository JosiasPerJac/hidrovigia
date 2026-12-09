"""Extrae conteos verificables del inventario MSP y conserva incidencias de cobertura."""

import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
import logging
from pathlib import Path
import re
import sys

import pdfplumber
from filelock import FileLock, Timeout as BloqueoOcupado

from ingesta.msp.conteos import PROVINCIAS, identificar_periodo, normalizar, semanalizar, validar_conteos
from ingesta.msp.descargar_gacetas import ahora, guardar_csv, guardar_json, sha256
from ingesta.msp.tablas_pdf import leer_tabla
from ingesta.msp.artefactos import TABLAS, sha_archivo


RAIZ=Path(__file__).resolve().parents[2]
ENFERMEDADES={"vectoriales":"dengue","zoonoticas":"leptospirosis"}


def contrastar_narrativa(palabras,periodo,nacional):
    texto=' '.join(w['text'] for w in sorted(palabras,key=lambda w:(round(w['top']/3),w['x0'])))
    normal=normalizar(texto)
    anio,semana=periodo
    contexto=rf'(?:ANO\s+{anio}(?!\d).{{0,30}}?SE\s+0?{semana}(?!\d)|SE\s+0?{semana}(?!\d).{{0,20}}?ANO\s+{anio}(?!\d))'
    patron=contexto+r'.{0,35}?(?:NOTIFIC(?:ADO|ARON)|REPORT(?:ADO|ARON))\s+([\d][\d. ]*)\s+CASOS?\b'
    controles=[]
    for m in re.finditer(patron,normal):
        total=int(m[1].replace('.','').replace(' ',''))
        controles.append({'total_narrativa':total,'total_tabla':nacional['total'],
                          'estado':'coincidente' if total==nacional['total'] else 'total_narrativo_discrepante',
                          'texto':m[0],'procedencia':'parrafo_anterior_a_tabla'})
    return controles


def contrastar_indice(doc):
    if (doc["estado"]=="ok" and "etiquetas_indice" in doc
            and (doc["anio"],doc["semana_epi"]) not in {tuple(p) for p in doc["etiquetas_indice"]}):
        return {**doc,"estado":"periodo_indice_discrepante"}
    return doc


def elegir_documentos(documentos):
    grupos=defaultdict(list)
    for doc in documentos:
        if contrastar_indice(doc)["estado"]=="ok":
            grupos[(doc["enfermedad"],doc["anio"],doc["semana_epi"])].append(doc)
    filas=[]
    conflictos=[]
    for clave,docs in sorted(grupos.items()):
        firmas={tuple((f["provincia_cod"],f["casos_acumulados"],f["casos_semana"])
                      for f in d["observaciones"]) for d in docs}
        if len(firmas)>1:
            conflictos.append({"enfermedad":clave[0],"anio":clave[1],"semana_epi":clave[2],
                               "sha256":[d["sha256"] for d in docs],"estado":"versiones_discrepantes"})
            continue
        elegido=min(docs,key=lambda d:d["sha256"])
        for observacion in elegido["observaciones"]:
            filas.append({**observacion,"enfermedad":clave[0],"anio":clave[1],"semana_epi":clave[2],
                          "sha256":elegido["sha256"],"pagina":elegido.get("pagina")})
    return filas,conflictos


def _cabecera(palabras,enfermedad):
    patron=r"^(?:DENGUE|(?:ENFERMEDADES|GACETA).*DENGUE)" if enfermedad=="dengue" else r"^(?:LEPTOSPIR|(?:ENFERMEDADES|GACETA).*LEPTOSPIR)"
    lineas=[]
    for w in sorted([w for w in palabras if w["top"]<200],key=lambda w:w["top"]):
        if not lineas or abs(w["top"]-lineas[-1][0]["top"])>3:
            lineas.append([w])
        else:
            lineas[-1].append(w)
    for linea in lineas:
        compacto="".join(re.sub(r"[^A-Z]","",normalizar(w["text"])) for w in sorted(linea,key=lambda w:w["x0"]))
        if not re.search(patron,compacto):
            continue
        y=min(w["top"] for w in linea)
        fin=max(w["bottom"] for w in linea)
        banda=sorted([v for v in palabras if y-4<=v["top"]<=fin+18],key=lambda v:(round(v["top"]/3),v["x0"]))
        texto=" ".join(v["text"] for v in banda)
        try:
            return identificar_periodo(texto),texto
        except ValueError:
            compacto_banda=re.sub(r"[^A-Z0-9-]","",normalizar(texto))
            semanas={int(s) for s in re.findall(r"SE(?:0?1(?:-|A)(?:SE)?)?(\d{1,2})",compacto_banda)}
            if len(semanas)==1:
                cuerpo=" ".join(v["text"] for v in sorted(palabras,key=lambda v:(round(v["top"]/3),v["x0"])))
                cuerpo=re.sub(r"[^A-Z0-9]","",normalizar(cuerpo))
                menciones=re.findall(r"(?:PARAELANO|ENELANO)(20\d{2}).{0,35}?SE(?:0?1A(?:SE)?)?(\d{1,2})",cuerpo)
                anios={int(a) for a,s in menciones if int(s)==next(iter(semanas))}
                if len(anios)==1:
                    anio=next(iter(anios));semana=next(iter(semanas))
                    if 2020<=anio<=2026 and 1<=semana<=53:
                        return (anio,semana),texto+f"; año contrastado en el párrafo de SE{semana}: {anio}"
    raise ValueError("Sin cabecera verificable de la enfermedad")


def analizar_documento(ruta,enfermedad,cache_palabras):
    errores=[]
    tasas=None
    with pdfplumber.open(ruta) as pdf:
        preferidas=[1,3,0] if enfermedad=="dengue" else [0]
        candidatos=list(dict.fromkeys(i for i in preferidas+list(range(len(pdf.pages))) if i<len(pdf.pages)))
        for indice in candidatos:
            base={}
            archivo_cache=cache_palabras/f"{ruta.stem}-p{indice+1}.json"
            if archivo_cache.exists():
                datos=json.loads(archivo_cache.read_text(encoding="utf-8"))
            else:
                pagina=pdf.pages[indice]
                palabras=pagina.extract_words(x_tolerance=1,y_tolerance=2)
                datos={"ancho":pagina.width,"palabras":[{k:w[k] for k in ("text","x0","x1","top","bottom")} for w in palabras]}
                guardar_json(archivo_cache,datos)
            try:
                periodo,cabecera=_cabecera(datos["palabras"],enfermedad)
                tabla=leer_tabla(datos["palabras"],datos["ancho"])
                base={"anio":periodo[0],"semana_epi":periodo[1],"pagina":indice+1,"cabecera":cabecera}
                if tabla["tipo"]!="conteos":
                    tasas={**base,"estado":"solo_tasas" if tabla["tipo"]=="tasas" else "formato_no_soportado"}
                    continue
                base['rotulos_columnas']=tabla['rotulos_columnas']
                if tabla['incidencias_periodo']:
                    errores.append({**base,'estado':'intervalo_tabla_discrepante','errores':tabla['incidencias_periodo']})
                    continue
                if tabla["semana_tabla"] is not None and tabla["semana_tabla"]!=periodo[1]:
                    errores.append({**base,"estado":"semana_tabla_discrepante","semana_tabla":tabla["semana_tabla"]})
                    continue
                observaciones=validar_conteos(tabla["filas"],tabla["nacional"])
                controles=contrastar_narrativa([w for w in datos['palabras'] if w['top']<tabla['cabecera_y']],periodo,tabla['nacional'])
                return {**base,"estado":"ok","observaciones":observaciones,"nacional":tabla["nacional"],
                        'controles_narrativos':controles}
            except ValueError as error:
                errores.append({**base,"pagina":indice+1,"estado":"no_validado","error":str(error)})
    if tasas:
        return {**tasas,"incidencias":errores}
    return {"estado":"no_validado","incidencias":errores or [{"error":"No se identificó la página de la enfermedad"}]}


def _ejecutar(directorio,anios):
    directorio=Path(directorio).resolve()
    inventario=json.loads((directorio/"inventario.json").read_text(encoding="utf-8"))
    with (RAIZ/"data/geo/catalogo_provincias.csv").open(encoding="utf-8") as entrada:
        catalogo={f["provincia_cod"]:f["provincia"] for f in csv.DictReader(entrada)}
    if catalogo!=PROVINCIAS:
        raise ValueError("El catálogo provincial no coincide con el catálogo verificado")
    salida=directorio/"tablas"
    salida.mkdir(exist_ok=True)
    cache=directorio/"extraccion"
    cache.mkdir(exist_ok=True)
    palabras=cache/"palabras-v1"
    palabras.mkdir(exist_ok=True)
    codigo=hashlib.sha256(b"".join((Path(__file__).with_name(n)).read_bytes() for n in ("conteos.py","tablas_pdf.py","extraer_casos.py"))).hexdigest()[:16]
    agrupados=defaultdict(list)
    for f in inventario["gacetas"]:
        if f["estado"]=="descargado" and f["anio"] in anios:
            agrupados[(f["serie"],f["sha256"])].append(f)
    documentos=[]
    for i,((serie,resumen),referencias) in enumerate(sorted(agrupados.items()),1):
        ruta=directorio/referencias[0]["ruta"]
        if sha256(ruta)!=resumen:
            raise ValueError(f"Original alterado: {ruta}")
        cache_doc=cache/f"{serie}-{resumen}-{codigo}.json"
        if cache_doc.exists():
            doc=json.loads(cache_doc.read_text(encoding="utf-8"))
        else:
            doc=analizar_documento(ruta,ENFERMEDADES[serie],palabras)
            guardar_json(cache_doc,doc)
        doc={**doc,"sha256":resumen,"enfermedad":ENFERMEDADES[serie],"url":referencias[0]["url"],
             "etiquetas_indice":sorted({(f["anio"],f["semana_epi"]) for f in referencias})}
        doc=contrastar_indice(doc)
        documentos.append(doc)
        if i%20==0 or i==len(agrupados):
            print(f"PDF {i}/{len(agrupados)}: {dict(Counter(d['estado'] for d in documentos))}",flush=True)
    filas,conflictos=elegir_documentos(documentos)
    filas=semanalizar(filas)
    campos=["enfermedad","provincia_cod","provincia","anio","semana_epi","casos_semana","casos_acumulados",
            "metodo","estado","provincia_omitida","sha256","pagina"]
    for enfermedad in ENFERMEDADES.values():
        guardar_csv(salida/f"{enfermedad}.csv",[f for f in filas if f["enfermedad"]==enfermedad],campos)
    cobertura=[]
    for enfermedad in ENFERMEDADES.values():
        for anio in anios:
            ds=[d for d in documentos if d["enfermedad"]==enfermedad and any(p[0]==anio for p in d["etiquetas_indice"])]
            fs=[f for f in filas if f["enfermedad"]==enfermedad and f["anio"]==anio]
            cobertura.append({"enfermedad":enfermedad,"anio":anio,"documentos":len(ds),
                              "estados_documentos":dict(Counter(d["estado"] for d in ds)),
                              "semanas_con_conteos":len({f["semana_epi"] for f in fs}),
                              "filas_semanales_validas":sum(f["estado"]=="ok" for f in fs),
                              "estados_filas":dict(Counter(f["estado"] for f in fs))})
    control={"generado_utc":ahora(),"version_extractor":codigo,"anios":anios,"cobertura":cobertura,
             "documentos":documentos,"conflictos":conflictos,"descarga_resumen":inventario["resumen"],
             "nota":"No se convierten tasas a casos; no se reparte entre semanas un acumulado que atraviesa un hueco"}
    guardar_csv(salida/"documentos.csv",documentos,["enfermedad","sha256","anio","semana_epi","pagina","estado","url"])
    control['inventario_sha256']=sha_archivo(directorio/'inventario.json')
    control['tablas_sha256']={n:sha_archivo(salida/n) for n in sorted(TABLAS)}
    guardar_json(salida/"control.json",control)
    print(json.dumps(cobertura,ensure_ascii=False),flush=True)
    return control


def ejecutar(directorio,anios):
    with FileLock(Path(directorio)/".descarga.lock",timeout=0):
        return _ejecutar(directorio,anios)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directorio",type=Path,default=RAIZ/"data/msp")
    parser.add_argument("--anios",nargs="+",type=int,choices=range(2020,2027),default=list(range(2020,2027)))
    parser.add_argument("--permitir-cobertura-parcial",action="store_true",
                        help="Aceptar huecos documentados; no desactiva controles ni crea casos")
    args=parser.parse_args()
    logging.getLogger("pdfminer").setLevel(logging.ERROR)
    logging.getLogger("pypdf").setLevel(logging.ERROR)
    try:
        control=ejecutar(args.directorio,sorted(set(args.anios)))
    except (OSError,ValueError,KeyError,BloqueoOcupado) as error:
        print(f"Error: {error}",file=sys.stderr)
        return 1
    if not control["documentos"]:
        return 1
    return 0 if args.permitir_cobertura_parcial or (all(d["estado"]=="ok" for d in control["documentos"]) and not control["conflictos"]) else 1


if __name__=="__main__":
    sys.exit(main())
