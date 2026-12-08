"""Paramètres communs aux requêtes de streaming (checkpoints, cadence)."""

import os

from surgecity.config import path

TRIGGER = os.getenv("STREAM_TRIGGER", "10 seconds")
MAX_OFFSETS = os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000")


def ckpt(name: str) -> str:
    """Emplacement du checkpoint d'une requête (reprise exacte après redémarrage)."""
    return path("checkpoints", name)
