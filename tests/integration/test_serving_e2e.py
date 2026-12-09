"""Tests d'intégration (stack démarrée) : pytest -m integration -o addopts="" """
 
import os
 
import psycopg2
import pytest
 
pytestmark = pytest.mark.integration
 
 
@pytest.fixture(scope="module")
def cur():
    conn = psycopg2.connect(
        host=os.getenv("SERVING_PG_HOST", "localhost"),
        port=int(os.getenv("SERVING_PG_PORT", "5433")),
        dbname="serving",
        user="serving",
        password=os.environ["SERVING_PG_PASSWORD"],
    )
    yield conn.cursor()
    conn.close()
 
 
def scalar(cur, sql):
    cur.execute(sql)
    return cur.fetchone()[0]
 
 
def test_speed_layer_fed(cur):
    assert scalar(cur, "select count(*) from demand_realtime") > 0
 
 
def test_great_expectations_ran_on_every_path(cur):
    assert scalar(cur, "select count(distinct pipeline) from quality_metrics") == 2  # batch + speed
 
 
def test_dirty_rows_were_rejected(cur):
    assert scalar(cur, "select coalesce(sum(rows_rejected),0) from quality_metrics where pipeline='speed'") > 0
 
 
def test_batch_speed_consistency(cur):
    diff = scalar(cur, "select mean_abs_diff from reconciliation_metrics order by ts desc limit 1")
    assert diff is None or diff < 0.5  # logique partagée => écart quasi nul
 
 
def test_predictions_cover_all_zones(cur):
    assert scalar(cur, "select count(distinct zone) from predictions") >= 200
    assert scalar(cur, "select max(surge_multiplier) from predictions") <= 2.5
