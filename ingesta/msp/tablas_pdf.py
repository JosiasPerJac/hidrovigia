"""Lectura geométrica de tablas provinciales; tasas y conteos se distinguen."""

import re
from statistics import median

from ingesta.msp.conteos import PROVINCIAS, normalizar, provincia_codigo


def _compacto(texto):
    return re.sub(r"[^A-Z0-9]", "", normalizar(texto))


def _centro(palabra):
    return (palabra["x0"]+palabra["x1"])/2


def _y(palabra):
    return (palabra["top"]+palabra["bottom"])/2


def _es_tasa(palabra):
    return palabra["text"][:1].isupper() and _compacto(palabra["text"]).startswith("TASA")


def _conteo(texto):
    if not texto:
        return None
    texto=texto.replace(" ","")
    if not re.fullmatch(r"(?:\d{1,3}(?:\.\d{3})+|\d+)",texto):
        raise ValueError(f"Celda no interpretable como conteo: {texto!r}")
    return int(texto.replace(".","").replace(" ",""))


def leer_tabla(palabras, ancho):
    palabras=[w for w in palabras if 0 <= w["x0"] < ancho and w["top"] >= 0]
    lineas=[]
    for w in sorted(palabras,key=lambda w:w["top"]):
        if not lineas or abs(w["top"]-lineas[-1][0]["top"])>3:
            lineas.append([w])
        else:
            lineas[-1].append(w)
    cabeceras=[w for w in palabras if _compacto(w["text"]) in {"PROVINCIA","PROVINCIAS","PROVDOMIC","PROVDOMICILIO"}
               and w["x0"] < ancho*.25 and (w["text"][:1].isupper() or "DOMIC" in _compacto(w["text"]))]
    for linea in lineas:
        prefijo=[]
        for w in sorted(linea,key=lambda w:w["x0"]):
            if _compacto(w["text"]).startswith("SE") or _compacto(w["text"])=="TOTAL":
                break
            if w["x0"]>=ancho*.3:
                break
            prefijo.append(w)
        compacto="".join(_compacto(w["text"]) for w in prefijo)
        if prefijo and compacto in {"PROVINCIA","PROVINCIAS","PROVDOMIC","PROVDOMIC1","PROVDOMICILIO"}:
            cabeceras.append({**prefijo[0],"text":"Prov.Domic" if "DOMIC" in compacto else "PROVINCIA",
                              "x1":prefijo[-1]["x1"]})
    for w in palabras:
        if _compacto(w["text"])=="PROV" and w["x0"]<ancho*.25:
            otros=[v for v in palabras if _compacto(v["text"]).startswith("DOMIC")
                   and abs(_y(v)-_y(w))<2 and -3<=v["x0"]-w["x1"]<10]
            if otros:
                v=min(otros,key=lambda v:v["x0"])
                cabeceras.append({**w,"text":"Prov.Domic","x1":v["x1"]})
    errores=[]
    for cabecera in sorted(cabeceras,key=_y):
        try:
            return _desde_cabecera(palabras,ancho,cabecera)
        except ValueError as error:
            errores.append(str(error))
    raise ValueError("Sin tabla provincial interpretable: "+"; ".join(errores))


def _desde_cabecera(palabras,ancho,cabecera):
    fila=sorted([w for w in palabras if abs(_y(w)-_y(cabecera)) < 3.5
                 and cabecera["x0"] <= w["x0"] < ancho*.7],key=lambda w:w["x0"])
    ses=[w for w in fila if re.fullmatch(r"SE(?:\d.*)?",_compacto(w["text"]))]
    totales=[w for w in fila if _compacto(w["text"])=="TOTAL" and w["x0"]>cabecera["x1"]]
    if ses and not totales:
        superiores=[w for w in palabras if _compacto(w["text"]).startswith("TOTAL")
                    and cabecera["top"]-15<w["top"]<cabecera["top"]
                    and ses[-1]["x1"]<w["x0"]<ancho*.7]
        if superiores:
            totales=[min(superiores,key=lambda w:w["x0"])]
    if not ses and not totales:
        raise ValueError("La palabra provincia no tiene encabezados numéricos de tabla")
    antes=[w for w in palabras if cabecera["top"]-60 <= w["top"]<cabecera["top"]
           and cabecera["x0"] <= w["x0"]<ancho*.65]
    if len(ses) == 2 and len(totales) == 1:
        inicios=ses+totales
        roles=["previo","semanal","total"]
    elif len(ses) == 1 and not totales:
        periodo="".join(w["text"] for w in fila if w["x0"] >= ses[0]["x0"])
        if not re.search(r"(?:0?1)(?:-|a|A)\d",periodo):
            raise ValueError("Una columna SE sin rango acumulado no determina su tipo")
        inicios=ses
        roles=["total"]
    elif not ses and len(totales)==1 and not any(_compacto(w['text']) in {'DCSA','DG','DSSA'} for w in fila):
        inicios=totales
        roles=["total"]
    elif len(ses)==4 and len(totales)==2 and any(_compacto(w["text"])=="CASOS" for w in antes):
        inicios=sorted(ses+totales,key=lambda w:w["x0"])
        roles=["previo","semanal",None,None,"total",None]
    elif len(ses)==6 and len(totales)==1 and {"DCSA","DG","DSSA"}<={_compacto(w["text"]) for w in antes} and not any(_es_tasa(w) and w["x0"]<totales[0]["x1"] for w in antes):
        inicios=sorted(ses+totales,key=lambda w:w["x0"])
        roles=["previo","semanal"]*3+["total"]
    elif len(ses)==12 and len(totales)==2 and {"DCSA","DG","DSSA"}<={_compacto(w["text"]) for w in antes} and any(_compacto(w["text"])=="CASOS" for w in antes):
        inicios=sorted(ses+totales,key=lambda w:w["x0"])
        roles=["previo","semanal",None,None]*3+["total",None]
    else:
        if any(_compacto(w["text"])=="CASOS" for w in antes):
            return {"tipo":"columnas_multiples","cabecera_y":cabecera["top"]}
        if any(_es_tasa(w) for w in antes):
            return {"tipo":"tasas","cabecera_y":cabecera["top"]}
        return {"tipo":"columnas_multiples","cabecera_y":cabecera["top"]}
    anclas=[]
    rotulos=[]
    for i,inicio in enumerate(inicios):
        fin=inicios[i+1]["x0"] if i+1<len(inicios) else inicio["x1"]+1
        grupo=[w for w in fila if inicio["x0"]<=w["x0"]<fin] or [inicio]
        anclas.append((inicio["x0"]+max(w["x1"] for w in grupo))/2)
        rotulos.append("".join(w["text"] for w in grupo))
    semanas=[]
    for rol,rotulo in zip(roles,rotulos):
        if rol=="semanal" or len(inicios)==1 and rotulo.upper().startswith("SE"):
            numeros=re.findall(r"\d+",rotulo)
            if numeros:
                semanas.append(int(numeros[-1]))
    if len(set(semanas))>1:
        raise ValueError("Las columnas declaran semanas distintas")
    incidencias_periodo=[]
    for rol,rotulo in zip(roles,rotulos):
        compacto=normalizar(rotulo).replace(' ','').replace('–','-').replace('—','-').replace('SE','')
        if rol=='previo':
            rango=re.fullmatch(r'0?1(?:[-A]0?(\d+))?',compacto)
            if not rango or not semanas or (int(rango[1]) if rango[1] else 1)!=semanas[0]-1:
                incidencias_periodo.append(f'Intervalo previo incompatible: {rotulo}')
        elif rol=='semanal' and (not re.fullmatch(r'\d{1,2}',compacto) or int(compacto)!=semanas[0]):
            incidencias_periodo.append(f'Intervalo semanal ambiguo: {rotulo}')
    if None in roles:
        pares=[(j,j+1) for j in range(0,len(anclas)-2,2)]+[(len(anclas)-2,),(len(anclas)-1,)]
        centros=[sum(anclas[j] for j in grupo)/len(grupo) for grupo in pares]
        unidades=[set() for _ in pares]
        for w in antes:
            unidad=_compacto(w['text'])
            if unidad in {'CASOS','TASA'}:
                pos=min(range(len(centros)),key=lambda j:abs(_centro(w)-centros[j]))
                unidades[pos].add(unidad)
        esperadas=[{'CASOS'} if i%2==0 else {'TASA'} for i in range(len(pares))]
        if unidades!=esperadas:
            return {'tipo':'columnas_multiples','cabecera_y':cabecera['top']}
    derecha=max(w["x1"] for w in grupo)+max(5,inicios[-1]["bottom"]-inicios[-1]["top"]) if len(anclas)>1 else anclas[-1]+45
    antes=[w for w in antes if w["x0"]<derecha]
    if None not in roles and any(_es_tasa(w) for w in antes):
        return {"tipo":"tasas","cabecera_y":cabecera["top"]}
    nombre_fin=inicios[0]["x0"]-2
    controles=sorted([w for w in palabras if _compacto(w["text"])=="TOTAL"
                       and cabecera["x0"]-1<=_centro(w)<nombre_fin and w["top"]>cabecera["bottom"]+1
                       and any(re.fullmatch(r"[\d.,]+",v["text"]) and _centro(v)>=nombre_fin
                               and v["x0"]<derecha and abs(_y(v)-_y(w))<3 for v in palabras)],key=_y)
    if not controles:
        raise ValueError("Falta la fila Total nacional")
    control=controles[0]
    nombre_palabras=sorted([w for w in palabras if cabecera["x0"]-1<=w["x0"]
                           and _centro(w)<nombre_fin and cabecera["bottom"]+1<w["top"] and _y(w)<_y(control)-2],key=_y)
    lineas=[]
    for w in nombre_palabras:
        if not lineas or abs(_y(w)-lineas[-1]["y"])>2:
            lineas.append({"y":_y(w),"palabras":[w]})
        else:
            lineas[-1]["palabras"].append(w)
    etiquetas=[]
    i=0
    while i<len(lineas):
        mejor=None
        acumulado=[]
        for j in range(i,min(i+3,len(lineas))):
            acumulado+=sorted(lineas[j]["palabras"],key=lambda w:w["x0"])
            nombre=" ".join(w["text"] for w in acumulado)
            try:
                provincia_codigo(nombre)
                mejor=(j,nombre,(_y(acumulado[0])+_y(acumulado[-1]))/2)
            except ValueError:
                pass
            compacto=_compacto(nombre)
            if not any(n.replace(" ","").startswith(compacto) for n in PROVINCIAS.values()):
                break
        if mejor:
            j,nombre,y=mejor
            etiquetas.append({"text":nombre,"top":y-3,"bottom":y+3})
            i=j+1
        else:
            linea=lineas[i]
            nombre=" ".join(w["text"] for w in sorted(linea["palabras"],key=lambda w:w["x0"]))
            etiquetas.append({"text":nombre,"top":linea["y"]-3,"bottom":linea["y"]+3})
            i+=1
    etiquetas.append(control)
    if len(etiquetas)<2:
        raise ValueError("No hay filas provinciales antes del Total")
    alturas=[_y(w) for w in etiquetas]
    alto_fila=median([b-a for a,b in zip(alturas,alturas[1:])])
    filas=[]
    for i,etiqueta in enumerate(etiquetas):
        minimo=(alturas[i-1]+alturas[i])/2 if i else cabecera["bottom"]+1
        maximo=(alturas[i]+alturas[i+1])/2 if i+1<len(alturas) else alturas[i]+alto_fila/2
        cuerpo=sorted([w for w in palabras if minimo<=_y(w)<maximo and cabecera["x0"]-1<=w["x0"]<derecha],key=lambda w:w["x0"])
        nombre=etiqueta["text"]
        celdas=[[] for _ in anclas]
        for w in cuerpo:
            if _centro(w)>=nombre_fin:
                pos=min(range(len(anclas)),key=lambda j:abs(_centro(w)-anclas[j]))
                celdas[pos].append(w["text"])
        registro={"provincia":nombre,"previo":None,"semanal":None,"total":None}
        for rol,celda in zip(roles,celdas):
            if rol:
                valor=_conteo(" ".join(celda))
                if valor is not None:
                    registro[rol]=(registro[rol] or 0)+valor
        filas.append(registro)
    nacional=filas.pop()
    nacional.pop("provincia")
    return {"tipo":"conteos","filas":filas,"nacional":nacional,"cabecera_y":cabecera["top"],
            "semana_tabla":semanas[0] if semanas else None,"rotulos_columnas":rotulos,
            "incidencias_periodo":incidencias_periodo}
