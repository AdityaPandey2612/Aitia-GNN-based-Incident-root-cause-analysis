"""Request validation for RankRootCauses, independent of gRPC codegen.

The Go side already validates, but the model service must never trust its
input: shapes, finiteness and size limits are checked before inference.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Sequence

MAX_NODES = 200
MAX_EDGES = 4000


class ValidationError(ValueError):
    """Permanent request error: maps to RankResponse.REJECTED, never retried."""


@dataclass(frozen=True)
class Shape:
    window_slots: int
    node_features: int
    edge_features: int


def validate_request(shape: Shape, nodes: Sequence, edges: Sequence) -> None:
    """`nodes` items expose .values/.mask; `edges` expose .src/.dst/.values/.mask."""
    if not 0 < len(nodes) <= MAX_NODES:
        raise ValidationError(f"node count {len(nodes)} outside 1..{MAX_NODES}")
    if len(edges) > MAX_EDGES:
        raise ValidationError(f"edge count {len(edges)} exceeds {MAX_EDGES}")
    width = shape.window_slots * shape.node_features
    for i, n in enumerate(nodes):
        if len(n.values) != width or len(n.mask) != width:
            raise ValidationError(f"node {i}: expected {width} values and mask entries")
        if any(not math.isfinite(v) for v in n.values):
            raise ValidationError(f"node {i}: non-finite value")
    for k, e in enumerate(edges):
        if not (0 <= e.src < len(nodes) and 0 <= e.dst < len(nodes)) or e.src == e.dst:
            raise ValidationError(f"edge {k}: invalid endpoints {e.src}->{e.dst}")
        if len(e.values) != shape.edge_features or len(e.mask) != shape.edge_features:
            raise ValidationError(f"edge {k}: expected {shape.edge_features} features")
        if any(not math.isfinite(v) for v in e.values):
            raise ValidationError(f"edge {k}: non-finite value")
