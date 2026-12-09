"""Interpretación de los índices oficiales, sin inferir semanas de los nombres PDF."""

import re
import unicodedata
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup, NavigableString


ORIGEN = "https://www.salud.gob.ec/"
SERIES = {
    "vectoriales": ORIGEN + "gacetas-vectoriales/",
    "zoonoticas": ORIGEN + "enfermedades-zoonoticas/",
}
PATRON_SE = re.compile(r"\bSE\s*[-–—.:_ ]*\s*(\d{1,2})\s*[-–—.:_ ]+\s*(20\d{2})\b")
FAMILIAS = {"vectoriales": re.compile(r"VECTOR|DENGUE|\bETV\b"),
            "zoonoticas": re.compile(r"ZOONOTIC|LEPTOSPIR")}


def texto_normalizado(texto):
    return " ".join("".join(c for c in unicodedata.normalize("NFKD", texto.upper())
                            if not unicodedata.combining(c)).split())


def normalizar_url(url, base=ORIGEN):
    partes = urlsplit(urljoin(base, url.strip()))
    if (partes.scheme not in {"http", "https"}
            or partes.hostname not in {"www.salud.gob.ec", "salud.gob.ec"}
            or partes.username or partes.password or partes.port not in {None, 80, 443}):
        raise ValueError(f"URL fuera del sitio oficial del MSP: {url}")
    ruta = quote(partes.path, safe="/%:@-._~!$&'()*+,;=")
    return urlunsplit(("https", "www.salud.gob.ec", ruta, partes.query, ""))


def extraer_indices(html, base):
    indices = {}
    for enlace in BeautifulSoup(html, "html.parser").find_all("a", href=True):
        etiqueta = texto_normalizado(enlace.get_text(" ", strip=True))
        # Un cambio de estilo puede separar los dígitos entre etiquetas HTML.
        anio = re.fullmatch(r"GACETAS (?:DEL )?(2\s*0\s*2\s*[0-6])", etiqueta)
        if anio:
            anio = int(anio[1].replace(" ", ""))
            url = normalizar_url(enlace["href"], base)
            if anio in indices and indices[anio] != url:
                raise ValueError(f"Índices anuales contradictorios para {anio}")
            indices[anio] = url
    if not indices:
        raise ValueError("No se encontraron los índices anuales esperados")
    return indices


def _etiqueta(enlace, familia):
    propia = texto_normalizado(enlace.get_text(" ", strip=True))
    if PATRON_SE.search(propia) or ("GACETA" in propia and not familia.search(propia)):
        return propia
    if "GACETA" in propia and not re.search(r"\bSE\s*[-–—.:_ ]*\d", propia):
        return propia
    # En tablas nuevas el año puede estar separado en otro enlace de la misma celda.
    bloque = enlace.find_parent(["h1", "h2", "h3", "h4", "h5", "h6", "td", "p", "li"])
    if bloque:
        texto = texto_normalizado(bloque.get_text(" ", strip=True))
        if len(set(PATRON_SE.findall(texto))) == 1:
            return texto
    # Algunos índices antiguos tienen h4 anidados incorrectamente. Leer solo el
    # prefijo anterior al enlace evita adjudicarle las semanas de todos sus hijos.
    prefijo = ""
    for nodo in enlace.previous_elements:
        if getattr(nodo, "name", None) == "a":
            break
        if isinstance(nodo, NavigableString):
            prefijo = str(nodo) + " " + prefijo
            texto = texto_normalizado(prefijo)
            if PATRON_SE.search(texto):
                return texto
            if len(prefijo) > 600:
                break
    return propia


def extraer_gacetas(html, base, serie, anio):
    registros = {}
    omitidos = {}
    for enlace in BeautifulSoup(html, "html.parser").find_all("a", href=True):
        href = enlace["href"]
        if not urlsplit(href).path.lower().endswith(".pdf"):
            continue
        try:
            url = normalizar_url(href, base)
        except ValueError:
            omitidos[(href, "url_no_oficial")] = {"url": href, "motivo": "url_no_oficial"}
            continue
        etiqueta = _etiqueta(enlace, FAMILIAS[serie])
        pares = set(PATRON_SE.findall(etiqueta))
        motivo = None
        if not FAMILIAS[serie].search(etiqueta):
            motivo = "otra_coleccion"
        elif len(pares) != 1:
            motivo = "etiqueta_no_interpretable"
        else:
            semana, anio_etiqueta = map(int, next(iter(pares)))
            if anio_etiqueta != anio:
                motivo = "anio_no_coincide"
            elif not 1 <= semana <= 53:
                motivo = "semana_fuera_de_rango"
        if motivo:
            omitidos[(url, motivo)] = {"url": url, "etiqueta": etiqueta, "motivo": motivo}
            continue
        clave = (semana, url)
        registros[clave] = {"serie": serie, "anio": anio, "semana_epi": semana,
                            "url": url, "etiqueta_indice": etiqueta, "indice_url": base}
    return [registros[k] for k in sorted(registros)], list(omitidos.values())
