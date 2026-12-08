"""Pseudonymisation et généralisation (RGPD) : appliquées dès l'entrée en Silver."""

from pyspark.sql import Column
from pyspark.sql import functions as F

from surgecity.config import PII_SALT


def pseudonymize(col: Column, salt: str | None = None) -> Column:
    """Hachage salé SHA-256 : stable (jointures possibles) mais non réversible sans le sel."""
    s = salt if salt is not None else PII_SALT
    return F.sha2(F.concat_ws("|", F.lit(s), col.cast("string")), 256)


def age_band(birth_year: Column, ref_year: int = 2026) -> Column:
    """Généralisation : année de naissance -> tranche d'âge (minimisation)."""
    age = F.lit(ref_year) - birth_year
    return (
        F.when(birth_year.isNull(), F.lit("unknown"))
        .when(age < 25, F.lit("18-24"))
        .when(age < 35, F.lit("25-34"))
        .when(age < 50, F.lit("35-49"))
        .when(age < 65, F.lit("50-64"))
        .otherwise(F.lit("65+"))
    )
