"""Genera el Word editable de G6 a partir de informe.md.
Uso: python docs/generar-informe-word.py ruta/documento.docx
"""
import io
import re
import sys
from pathlib import Path

from PIL import Image
from docx import Document
from docx.enum.style import WD_STYLE_TYPE
from docx.enum.text import WD_ALIGN_PARAGRAPH as A, WD_TAB_ALIGNMENT
from docx.opc.constants import RELATIONSHIP_TYPE
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor

raiz = Path(__file__).resolve().parent
bloques = re.split(r"\n\s*\n", (raiz / "informe.md").read_text(encoding="utf-8").strip())
titulo = bloques[0].removeprefix("# ")
autores, universidad, asignatura, fecha = bloques[1:5]
salida = Path(sys.argv[1])
doc = Document()
doc.core_properties.title = titulo
doc.core_properties.author = autores
doc.core_properties.subject = asignatura
doc.core_properties.language = "es-EC"
seccion = doc.sections[0]
seccion.page_width = Inches(8.5)
seccion.page_height = Inches(11)
seccion.top_margin = seccion.bottom_margin = seccion.left_margin = seccion.right_margin = Inches(1)
seccion.header_distance = Inches(.30)
seccion.footer_distance = Inches(.38)

def xml(etiqueta, **atributos):
    nodo = OxmlElement("w:" + etiqueta)
    for clave, valor in atributos.items():
        nodo.set(qn("w:" + clave), str(valor))
    return nodo

def configurar_estilo(nombre, fuente="Calibri", puntos=11, espacio=2,
                      alineacion=A.LEFT, negrita=False, cursiva=False):
    if nombre not in doc.styles:
        doc.styles.add_style(nombre, WD_STYLE_TYPE.PARAGRAPH)
    estilo = doc.styles[nombre]
    estilo.font.name = fuente
    estilo.font.size = Pt(puntos)
    estilo.font.color.rgb = RGBColor(0, 0, 0)
    estilo.font.bold = negrita
    estilo.font.italic = cursiva
    rpr = estilo.element.get_or_add_rPr()
    for atributo in ("asciiTheme", "hAnsiTheme", "eastAsiaTheme", "cstheme"):
        rpr.rFonts.attrib.pop(qn("w:" + atributo), None)
    rpr.append(xml("lang", val="es-EC"))
    formato = estilo.paragraph_format
    formato.alignment = alineacion
    formato.line_spacing = espacio
    formato.space_before = formato.space_after = Pt(0)
    formato.widow_control = True
    return estilo

configurar_estilo("Normal").paragraph_format.first_line_indent = Inches(.5)
configurar_estilo("Resumen APA")
configurar_estilo("Referencia APA").paragraph_format.left_indent = Inches(.5)
doc.styles["Referencia APA"].paragraph_format.first_line_indent = Inches(-.5)
for nivel in range(1, 4):
    estilo = configurar_estilo(f"Heading {nivel}", alineacion=A.CENTER if nivel == 1 else A.LEFT,
                              negrita=True, cursiva=nivel == 3)
    estilo.paragraph_format.keep_with_next = True
configurar_estilo("Título del cuerpo", alineacion=A.CENTER, negrita=True).paragraph_format.keep_with_next = True
configurar_estilo("Número de elemento", negrita=True).paragraph_format.keep_with_next = True
configurar_estilo("Título de elemento", cursiva=True).paragraph_format.keep_with_next = True
configurar_estilo("Nota APA")
for nombre in ("Número de elemento", "Título de elemento", "Nota APA"):
    doc.styles[nombre].paragraph_format.line_spacing = Pt(22)
configurar_estilo("Celda APA", puntos=11, espacio=1.05)
configurar_estilo("Marca de página", puntos=10, espacio=1)
configurar_estilo("Carátula", fuente="Times New Roman", puntos=14, espacio=1.15, alineacion=A.CENTER)
configurar_estilo("Institución", fuente="Times New Roman", puntos=16, espacio=1.15,
                  alineacion=A.CENTER, negrita=True)
configurar_estilo("Título de carátula", fuente="Times New Roman", puntos=22, espacio=1.1,
                  alineacion=A.CENTER, cursiva=True)
configurar_estilo("Tipo de informe", fuente="Times New Roman", puntos=16, espacio=1.1,
                  alineacion=A.CENTER, negrita=True).font.color.rgb = RGBColor.from_string("741631")

def regla(parrafo, borde):
    bordes = xml("pBdr")
    bordes.append(xml(borde, val="single", sz=4, space=6, color="D9CED2"))
    parrafo._p.get_or_add_pPr().append(bordes)

def en_linea(parrafo, texto):
    patron = r"`([^`]+)`|\*\*([^*]+)\*\*|\*([^*]+)\*|\[([^\]]+)\]\((https?://[^)]+)\)|(https?://[^\s<>]+)"
    fin = 0
    for m in re.finditer(patron, texto):
        parrafo.add_run(texto[fin:m.start()])
        codigo, negrita, cursiva, rotulo, url, enlace = m.groups()
        if url or enlace:
            direccion = url or enlace
            relacion = parrafo.part.relate_to(direccion, RELATIONSHIP_TYPE.HYPERLINK, is_external=True)
            hipervinculo = xml("hyperlink")
            hipervinculo.set(qn("r:id"), relacion)
            run = xml("r")
            valor = xml("t")
            valor.text = rotulo or direccion
            run.append(valor)
            hipervinculo.append(run)
            parrafo._p.append(hipervinculo)
        else:
            run = parrafo.add_run(codigo or negrita or cursiva)
            run.bold = bool(negrita)
            run.italic = bool(cursiva)
        fin = m.end()
    parrafo.add_run(texto[fin:])
    return parrafo

def texto(valor, estilo="Normal"):
    return en_linea(doc.add_paragraph(style=estilo), " ".join(valor.split()))

def ilustracion(parrafo, recurso, alt, **tamano):
    imagen = parrafo.add_run().add_picture(recurso, **tamano)
    imagen._inline.docPr.set("descr", alt)

def recurso_portada(nombre, recorte=None, oscurecer=False):
    with Image.open(raiz / "portada" / nombre) as original:
        imagen = original.crop(recorte) if recorte else original.copy()
        if oscurecer:
            tinta = Image.new("RGBA", imagen.size, "#2E2528")
            tinta.putalpha(imagen.getchannel("A"))
            imagen = tinta
        destino = io.BytesIO()
        imagen.save(destino, format="PNG")
        return destino

logo = recurso_portada("uees.png", (72, 27, 513, 478))
encabezado = seccion.header.paragraphs[0]
encabezado.style = "Marca de página"
encabezado.paragraph_format.tab_stops.add_tab_stop(Inches(6.5), WD_TAB_ALIGNMENT.RIGHT)
ilustracion(encabezado, logo, "Universidad Espíritu Santo", height=Inches(.37))
encabezado.add_run("\t")
campo = xml("fldSimple", instr="PAGE")
run = xml("r")
valor = xml("t")
valor.text = "1"
run.append(valor)
campo.append(run)
encabezado._p.append(campo)

pie = seccion.footer.paragraphs[0]
pie.style = "Marca de página"
pie.paragraph_format.tab_stops.add_tab_stop(Inches(6.5), WD_TAB_ALIGNMENT.RIGHT)
pie.add_run(f"{asignatura}\t{autores}")
regla(pie, "top")

def portada_linea(valor, estilo="Carátula", antes=0):
    parrafo = texto(valor, estilo)
    parrafo.paragraph_format.space_before = Pt(antes)
    return parrafo

parrafo = portada_linea("", antes=8)
parrafo.paragraph_format.line_spacing = 1
ilustracion(parrafo, logo, "Emblema de la Universidad Espíritu Santo", height=Inches(1.34))
portada_linea(universidad.upper(), "Institución", 15)
portada_linea(asignatura, antes=5)
portada_linea(titulo, "Título de carátula", 53)
portada_linea("INFORME DE PROYECTO", "Tipo de informe", 34)
portada_linea("PRESENTADO POR", "Tipo de informe", 37)
portada_linea(autores, antes=7)
portada_linea(fecha, antes=32)
distintivos = portada_linea("", antes=37)
distintivos.alignment = A.LEFT
distintivos.paragraph_format.line_spacing = 1
distintivos.paragraph_format.tab_stops.add_tab_stop(Inches(6.5), WD_TAB_ALIGNMENT.RIGHT)
the = recurso_portada("the-2025.png", (16, 58, 536, 332), oscurecer=True)
qs = recurso_portada("qs.png", (89, 215, 565, 528))
ilustracion(distintivos, the, "Distintivo Times Higher Education 2025", height=Inches(.62))
distintivos.add_run("\t")
ilustracion(distintivos, qs, "Distintivo QS World University Rankings", height=Inches(.62))

anchos = [[119, 98, 106, 145], [150, 159, 159], [131, 105, 67, 65, 100],
          [95, 83, 47, 69, 63, 49, 62]]

def tabla(markdown, numero):
    lineas = [ln.strip().strip("|").split("|") for ln in markdown.splitlines()]
    filas = [lineas[0], *lineas[2:]]
    tabla_word = doc.add_table(rows=len(filas), cols=len(lineas[0]))
    tabla_word.autofit = False
    for columna, ancho in zip(tabla_word.columns, anchos[numero - 1]):
        columna.width = Pt(ancho)
        for celda in columna.cells:
            celda.width = Pt(ancho)
    for i, (fila, valores) in enumerate(zip(tabla_word.rows, filas)):
        trpr = fila._tr.get_or_add_trPr()
        trpr.append(xml("cantSplit"))
        if i == 0:
            trpr.append(xml("tblHeader"))
        for j, (celda, contenido) in enumerate(zip(fila.cells, valores)):
            parrafo = celda.paragraphs[0]
            parrafo.style = "Celda APA"
            if lineas[1][j].strip().endswith(":"):
                parrafo.alignment = A.RIGHT
            if i == 0:
                parrafo.add_run(contenido.strip()).bold = True
                parrafo.paragraph_format.keep_with_next = True
            else:
                en_linea(parrafo, contenido.strip())
            if i in (0, len(filas) - 1):
                bordes = xml("tcBorders")
                if i == 0:
                    bordes.append(xml("top", val="single", sz=6))
                bordes.append(xml("bottom", val="single", sz=4))
                celda._tc.get_or_add_tcPr().append(bordes)

def figura(markdown, numero):
    alt, ruta = re.fullmatch(r"!\[([^\]]*)\]\(([^)]+)\)", markdown).groups()
    ruta = raiz / ruta
    with Image.open(ruta) as imagen:
        ancho, alto = imagen.size
    limite = [181,122,103,130,121,128,175,250][numero-1]
    escala = min(468 / ancho, limite / alto)
    p = doc.add_paragraph(style="Nota APA")
    p.alignment = A.CENTER
    p.paragraph_format.line_spacing = 1
    p.paragraph_format.keep_with_next = True
    ilustracion(p, str(ruta), alt, width=Pt(ancho * escala))

figuras = []
i = 5
referencias = resumen = False
while i < len(bloques):
    bloque = bloques[i]
    if bloque in ("## Resumen", "## Introducción", "## Referencias"):
        resumen = bloque == "## Resumen"
        referencias = bloque == "## Referencias"
        p = texto(titulo if bloque == "## Introducción" else bloque[3:],
                  "Título del cuerpo" if bloque == "## Introducción" else "Heading 1")
        p.paragraph_format.page_break_before = True
    elif bloque.startswith("#"):
        nivel, nombre = bloque.split(" ", 1)
        texto(nombre, f"Heading {len(nivel)-1}")
    elif etiqueta := re.fullmatch(r"\*\*(Tabla|Figura) (\d+)\*\*", bloque):
        clase, numero = etiqueta.group(1), int(etiqueta.group(2))
        nota = bloques[i+3] if i+3 < len(bloques) and bloques[i+3].startswith("*Nota.*") else ""
        if clase == "Figura":
            figuras.append((numero, bloques[i+1], bloques[i+2], nota))
        else:
            texto(f"Tabla {numero}", "Número de elemento")
            texto(bloques[i+1].strip("*"), "Título de elemento")
            tabla(bloques[i+2], numero)
            if nota:
                texto(nota, "Nota APA")
        i += 3 if nota else 2
    else:
        estilo = "Referencia APA" if referencias else "Resumen APA" if resumen else "Normal"
        texto(bloque, "Normal" if bloque.startswith("*Palabras clave:*") else estilo)
    i += 1

for numero, epigrafe, imagen, nota in figuras:
    p = texto(f"Figura {numero}", "Número de elemento")
    if numero in (1, 4, 7):
        p.paragraph_format.page_break_before = True
    else:
        p.paragraph_format.space_before = Pt(8)
    texto(epigrafe.strip("*"), "Título de elemento")
    figura(imagen, numero)
    if nota:
        texto(nota, "Nota APA")

salida.parent.mkdir(parents=True, exist_ok=True)
doc.save(salida)
