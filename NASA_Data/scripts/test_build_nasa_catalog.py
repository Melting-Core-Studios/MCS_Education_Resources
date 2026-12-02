import unittest
from unittest.mock import patch
from unittest.mock import Mock
from build_nasa_catalog import normalize_gaia_dr3_id, fetch_gaia_astrometry, ingest_rows, apply_documented_hierarchies, enrich_multi_star_positions

class CatalogTests(unittest.TestCase):
    def test_gaia_identifier(self):
        self.assertEqual(normalize_gaia_dr3_id("Gaia DR3 5853498713190525696"),"5853498713190525696")
        self.assertIsNone(normalize_gaia_dr3_id("35853498713190525696"))
        self.assertIsNone(normalize_gaia_dr3_id(5.853498713190526e18))
    def test_csv_precision(self):
        session=Mock()
        response=session.post.return_value
        response.text="SOURCE_ID,ra,dec,parallax,parallax_error\n5853498713190525696,217,-62,768,0.1\n"
        self.assertIn("5853498713190525696",fetch_gaia_astrometry(["5853498713190525696"],session))
    def test_hosts_and_hierarchy(self):
        rows=[{"hostname":"Proxima Cen","sy_snum":3,"pl_name":"Proxima Cen b","pl_orbsmax":0.04848,"pl_orbper":11.18465}]
        hosts=[{"hostname":n,"sy_name":"alf Cen"} for n in ("alf Cen A","alf Cen B","Proxima Cen")]
        result=ingest_rows(rows,"fixture",{"alf Cen":hosts},{"Proxima Cen":"alf Cen"})
        sy=apply_documented_hierarchies(result)[0]
        self.assertEqual(sy["name"],"Alpha Centauri")
        self.assertEqual(sy["planets"][0]["hostName"],"Proxima Centauri")
        self.assertEqual(sy["multi"]["outer"]["aTotalAU"],8700)
        self.assertNotIn("orbitAU",sy["stars"][1])
        self.assertNotIn("radiusEarth",sy["planets"][0])
    def test_unresolved_close_binary_not_given_fake_depth(self):
        system={"primaryName":"A","stars":[{"name":"A","gaiaDr3Id":"1"},{"name":"B","gaiaDr3Id":"2"}]}
        astro={"1":{"ra":10,"dec":20,"parallax":100,"parallax_error":1},
               "2":{"ra":10.0001,"dec":20,"parallax":100.1,"parallax_error":1}}
        with patch("build_nasa_catalog.fetch_gaia_astrometry",return_value=astro):
            report=enrich_multi_star_positions([system],Mock())
        self.assertEqual(report["positionedSystems"],0)
        self.assertNotIn("posAU",system["stars"][1])
        self.assertGreater(system["stars"][1]["relativeDistanceUncertaintyAU"],0)
if __name__=="__main__":unittest.main()
