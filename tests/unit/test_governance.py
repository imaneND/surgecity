import os
import sys
 
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from governance.catalog import find_pii_columns, load_dictionary  # noqa: E402
 
 
def test_pii_columns_detected_in_silver_and_gold_only():
    assert find_pii_columns("silver", ["trip_id", "email"]) == ["email"]
    assert find_pii_columns("gold", ["passenger_id", "zone"]) == ["passenger_id"]
    assert find_pii_columns("bronze", ["passenger_id"]) == []
 
 
def test_dictionary_is_complete():
    tables = load_dictionary()
    assert len(tables) >= 20
    for t in tables:
        assert {"layer", "table", "owner", "pii", "retention_days", "description"} <= set(t)
        assert t["pii"] in {"none", "pseudonymised", "restricted"}
        assert t["owner"] in {"A", "B", "C"}
