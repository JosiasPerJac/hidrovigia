"""Pruebas sin red con datos sintéticos; ejecutar con unittest."""

import copy
import unittest

from shapely.geometry import MultiPolygon, Polygon, mapping

from ingesta.geo.cargar_geo import (
    PROVINCIAS,
    area_geodesica,
    crear_catalogo,
    extraer_poblacion,
    normalizar_nombre,
)


def tabla_poblacion():
    nombres = list(PROVINCIAS.values())
    nombres[22] = "SANTO DOMINGO"
    filas = [[None, "POBLACIÓN TOTAL"], [None, "PROVINCIAS", 2019, 2020]]
    filas += [[None, nombre, 999, 1000 + i] for i, nombre in enumerate(nombres, 1)]
    filas += [[None, "ZONAS NO DELIMITADAS", 40, 50]]
    filas += [[None, "TOTAL PAÍS", 0, sum(range(1001, 1025)) + 50]]
    filas += [[None, "POBLACIÓN TOTAL DEL ÁREA URBANA"]]
    filas += [[None, nombre, 1, 2] for nombre in nombres]
    return filas


def limites():
    poligono = Polygon([(-80, 0), (-79, 0), (-79, 1), (-80, 1), (-80, 0)])
    features = [
        {
            "type": "Feature",
            "properties": {"adm1_srcid": f"EC{cod}", "adm1_name": nombre},
            "geometry": mapping(poligono),
        }
        for cod, nombre in PROVINCIAS.items()
    ]
    features.append({
        "type": "Feature",
        "properties": {"adm1_srcid": "EC90", "adm1_name": "Zona No Delimitada"},
        "geometry": mapping(poligono),
    })
    return {
        "type": "FeatureCollection",
        "crs": {"type": "name", "properties": {"name": "urn:ogc:def:crs:OGC:1.3:CRS84"}},
        "features": features,
    }


class PoblacionTest(unittest.TestCase):
    def test_total_2020_no_se_sustituye_por_urbano(self):
        poblacion, control = extraer_poblacion(tabla_poblacion())
        self.assertEqual(poblacion["01"], 1001)
        self.assertEqual(poblacion["23"], 1023)
        self.assertEqual(len(poblacion), 24)
        self.assertEqual(control["poblacion_no_delimitada"], 50)
        self.assertEqual(control["total_nacional"], sum(poblacion.values()) + 50)

    def test_rechaza_total_inconsistente_y_provincia_ausente(self):
        filas = tabla_poblacion()
        filas[2][3] += 1
        with self.assertRaisesRegex(ValueError, "total nacional"):
            extraer_poblacion(filas)
        filas = tabla_poblacion()
        del filas[2]
        with self.assertRaisesRegex(ValueError, "provincias"):
            extraer_poblacion(filas)

    def test_rechaza_duplicado_desconocido_y_valor_invalido(self):
        for cambio in ("duplicado", "desconocido", "negativo", "decimal", "vacio"):
            filas = tabla_poblacion()
            if cambio == "duplicado":
                filas.insert(3, filas[2].copy())
            elif cambio == "desconocido":
                filas[2][1] = "PROVINCIA DESCONOCIDA"
            else:
                filas[2][3] = {"negativo": -1, "decimal": 1.5, "vacio": None}[cambio]
            with self.subTest(cambio=cambio), self.assertRaises(ValueError):
                extraer_poblacion(filas)

    def test_normaliza_tildes_espacios_y_alias_explicito(self):
        self.assertEqual(normalizar_nombre("  Los   Ríos "), "LOS RIOS")
        self.assertEqual(normalizar_nombre("Santo Domingo"), "SANTO DOMINGO DE LOS TSACHILAS")


class GeometriaTest(unittest.TestCase):
    def test_area_elipsoidal_huecos_islas_y_orientacion(self):
        exterior = [(0, 0), (1, 0), (1, 1), (0, 1), (0, 0)]
        hueco = [(0.2, 0.2), (0.8, 0.2), (0.8, 0.8), (0.2, 0.8), (0.2, 0.2)]
        base = area_geodesica(Polygon(exterior))
        self.assertAlmostEqual(base, 12308.77836, places=4)
        self.assertAlmostEqual(area_geodesica(Polygon(exterior[::-1])), base, places=7)
        perforado = Polygon(exterior, [hueco])
        self.assertAlmostEqual(area_geodesica(perforado), base - area_geodesica(Polygon(hueco)), places=7)
        isla = Polygon([(2, 0), (3, 0), (3, 1), (2, 1), (2, 0)])
        self.assertAlmostEqual(area_geodesica(MultiPolygon([perforado, isla])), area_geodesica(perforado) + base, places=7)

    def test_catalogo_24_codigos_texto_y_densidad(self):
        poblacion, _ = extraer_poblacion(tabla_poblacion())
        filas, geo, exclusion = crear_catalogo(limites(), poblacion)
        self.assertEqual([f["provincia_cod"] for f in filas], [f"{i:02}" for i in range(1, 25)])
        self.assertEqual(len(geo["features"]), 24)
        self.assertAlmostEqual(filas[0]["densidad_pob"], 1001 / filas[0]["area_km2"])
        self.assertEqual(exclusion["codigo_fuente"], "EC90")
        self.assertEqual(geo["features"][22]["properties"]["provincia_cod"], "23")

    def test_rechaza_crs_desconocido_codigos_y_geometrias_invalidas(self):
        poblacion, _ = extraer_poblacion(tabla_poblacion())
        casos = []
        base = limites()
        x = copy.deepcopy(base)
        x["crs"]["properties"]["name"] = "EPSG:32717"
        casos.append(x)
        x = copy.deepcopy(base)
        x["features"][0]["properties"]["adm1_srcid"] = "ECU.001"
        casos.append(x)
        x = copy.deepcopy(base)
        x["features"][0]["properties"]["adm1_name"] = "Guayas"
        casos.append(x)
        x = copy.deepcopy(base)
        x["features"].append(copy.deepcopy(x["features"][0]))
        casos.append(x)
        x = copy.deepcopy(base)
        x["features"].pop(0)
        casos.append(x)
        x = copy.deepcopy(base)
        x["features"][0]["geometry"] = mapping(Polygon([(0, 0), (1, 1), (1, 0), (0, 1), (0, 0)]))
        casos.append(x)
        for i, coleccion in enumerate(casos):
            with self.subTest(caso=i), self.assertRaises(ValueError):
                crear_catalogo(coleccion, poblacion)


if __name__ == "__main__":
    unittest.main()
