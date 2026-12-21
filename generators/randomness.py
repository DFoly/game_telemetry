"""Deterministic random streams used by the simulator.

Randomness is keyed by stable labels rather than consumed from one global RNG. That
keeps one player, session or day independent of iteration order and makes local
replays reproducible.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

import numpy as np


def _digest(seed: int, parts: tuple[Any, ...]) -> bytes:
    encoded = json.dumps([str(part) for part in parts], separators=(",", ":")).encode("utf-8")
    hasher = hashlib.sha256()
    hasher.update(str(seed).encode("ascii"))
    hasher.update(b"\0")
    hasher.update(encoded)
    return hasher.digest()


def rng_for(seed: int, *parts: Any) -> np.random.Generator:
    """Return a NumPy generator for a logical stream such as ("session", session_id)."""

    digest = _digest(seed, parts)
    entropy = [
        seed % (1 << 64),
        int.from_bytes(digest[:8], "big"),
        int.from_bytes(digest[8:16], "big"),
    ]
    return np.random.Generator(np.random.PCG64(np.random.SeedSequence(entropy)))


def unit_for(seed: int, *parts: Any) -> float:
    """A cheap deterministic uniform draw for hot-path jitter."""

    digest = _digest(seed, parts)
    return int.from_bytes(digest[:8], "big") / (1 << 64)


def probabilities(weights: list[float]) -> np.ndarray:
    """Normalise non-negative weights into a probability vector."""

    values = np.asarray(weights, dtype=float)
    total = float(values.sum())
    if total <= 0:
        raise ValueError("weights must have a positive sum")
    return values / total
