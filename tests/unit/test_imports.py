"""Garde-fou : tout module de la bibliothèque et tout job doit au moins s'importer."""
 
import importlib
import importlib.util
import pathlib
import sys
 
import pytest
 
ROOT = pathlib.Path(__file__).resolve().parents[2]
LIB = ["config", "schemas", "pii", "spark_session", "silver_rules", "gold_logic", "quality", "serving"]
JOBS = sorted((ROOT / "spark_jobs").glob("*/*.py"))
 
 
@pytest.mark.parametrize("name", LIB)
def test_library_module_imports(name):
    importlib.import_module(f"surgecity.{name}")
 
 
@pytest.mark.parametrize("job", JOBS, ids=lambda p: f"{p.parent.name}/{p.name}")
def test_job_imports_without_running(job):
    sys.path.insert(0, str(job.parent))  # comme spark-submit : le dossier du script est importable
    spec = importlib.util.spec_from_file_location(f"job_{job.stem}", job)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)  # le bloc __main__ n'est pas exécuté
