import importlib.util
import unittest
from pathlib import Path

MODULE = Path(__file__).with_name("crawler.py")
SPEC = importlib.util.spec_from_file_location("maisonmatch_crawler", MODULE)
crawler = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(crawler)

class ExtractionTests(unittest.TestCase):
    def test_extracts_jsonld_property_and_offer(self):
        html = """
        <html><head><title>Maison à vendre - Exemple</title>
        <script type="application/ld+json">
        {"@context":"https://schema.org","@type":"House","name":"Maison en pierre",
         "description":"Belle maison avec jardin","image":["/photo.jpg"],
         "address":{"@type":"PostalAddress","addressLocality":"Montcuq","postalCode":"46800"},
         "offers":{"@type":"Offer","price":"219000","priceCurrency":"EUR"}}
        </script></head><body></body></html>
        """
        row = crawler.extract_listing("https://agency.example/annonce/maison-1", html, "agency.example")
        self.assertIsNotNone(row)
        self.assertEqual(row["title"], "Maison en pierre")
        self.assertEqual(row["price_eur"], 219000)
        self.assertEqual(row["city"], "Montcuq")
        self.assertEqual(row["postal_code"], "46800")
        self.assertIn("https://agency.example/photo.jpg", row["image_urls"])

    def test_ignores_generic_page_without_listing_signals(self):
        html = "<html><head><title>Contactez notre agence</title></head><body>Contact</body></html>"
        row = crawler.extract_listing("https://agency.example/contact", html, "agency.example")
        self.assertIsNone(row)


    def test_extracts_multilingual_amenities(self):
        html = """
        <html><head><title>Villa avec piscine</title></head>
        <body><p>Maison avec piscine privée, grand jardin et terrasse. Prix : 225 000 €</p></body></html>
        """
        row = crawler.extract_listing("https://agency.example/annonce/villa-2", html, "agency.example")
        self.assertIsNotNone(row)
        self.assertTrue(row["swimming_pool"])
        self.assertTrue(row["garden"])
        self.assertTrue(row["terrace"])
        self.assertIn("swimming_pool", row["features"])

    def test_dutch_amenity_terms(self):
        html = """
        <html><head><title>Woning te koop</title></head>
        <body><p>Zwembad, tuin en terras aanwezig.</p><p>Prijs: 325 000 €</p></body></html>
        """
        row = crawler.extract_listing("https://agency.example/annonce/woning-3", html, "agency.example")
        self.assertIsNotNone(row)
        self.assertTrue(row["swimming_pool"])
        self.assertTrue(row["garden"])
        self.assertTrue(row["terrace"])


    def test_detects_listing_with_numeric_url_and_body_price(self):
        html = """
        <html><head><title>Maison en pierre à vendre</title></head>
        <body><h1>Maison en pierre</h1>
        <p>Prix : 289 000 €</p><p>Surface 145 m2, 4 chambres, 2 salles de bain.</p>
        <p>Grande piscine, jardin et terrasse.</p></body></html>
        """
        row = crawler.extract_listing("https://agency.example/fr/123456", html, "agency.example")
        self.assertIsNotNone(row)
        self.assertEqual(row["price_eur"], 289000)
        self.assertEqual(row["bedrooms"], 4)
        self.assertEqual(row["bathrooms"], 2)
        self.assertTrue(row["swimming_pool"])
        self.assertTrue(row["garden"])
        self.assertTrue(row["terrace"])

    def test_price_normalization(self):
        self.assertEqual(crawler.normalize_price("219 000 €"), 219000)
        self.assertIsNone(crawler.normalize_price("nous consulter"))

if __name__ == "__main__":
    unittest.main()
