import importlib.util
import unittest
from pathlib import Path

MODULE = Path(__file__).with_name("stream_estate_import.py")
SPEC = importlib.util.spec_from_file_location("stream_estate_import", MODULE)
module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(module)

class StreamEstateMappingTests(unittest.TestCase):
    def test_maps_property_and_source_listing_urls(self):
        item = {
            "id": "prop-123",
            "attributes": {
                "type": "HOUSE", "transactionType": "SELL", "price": 245000,
                "surface": 132, "rooms": 5, "city": {"name": "Montcuq"},
                "postalCode": "46800", "latitude": 44.3, "longitude": 1.2,
                "listings": [{"url": "https://agency.example/annonce/123"}]
            }
        }
        row = module.flatten_property(item)
        self.assertEqual(row["id"], "prop-123")
        self.assertEqual(row["price_eur"], 245000)
        self.assertEqual(row["living_area_m2"], 132)
        self.assertEqual(row["city"], "Montcuq")
        self.assertEqual(row["listing_urls"], ["https://agency.example/annonce/123"])
        self.assertIn('"id":"prop-123"', row["raw_json"])

    def test_handles_missing_optional_fields(self):
        row = module.flatten_property({"id": "x", "attributes": {}})
        self.assertEqual(row["id"], "x")
        self.assertEqual(row["listing_urls"], [])
        self.assertIsNone(row["price_eur"])

if __name__ == "__main__":
    unittest.main()
