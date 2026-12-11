import unittest

from modelos import auc_roc, metricas


class Metricas(unittest.TestCase):
    def test_auc_trata_los_empates_como_medio_acierto(self):
        datos = [(1, 0.8), (0, 0.8), (1, 0.5), (0, 0.1)]
        self.assertEqual(auc_roc(datos), 0.625)
        self.assertIsNone(auc_roc([(1, 0.8)]))

    def test_umbral_inclusivo_y_f2_prioriza_recall(self):
        resultado = metricas([(1, 0.5), (1, 0.7), (0, 0.8), (0, 0.2)], 0.5)
        self.assertEqual((resultado["vp"], resultado["fp"], resultado["vn"], resultado["fn"]), (2, 1, 1, 0))
        self.assertEqual(resultado["recall"], 1)
        self.assertAlmostEqual(resultado["f1"], 0.8)
        self.assertAlmostEqual(resultado["f2"], 10 / 11)


if __name__ == "__main__":
    unittest.main(verbosity=2)
