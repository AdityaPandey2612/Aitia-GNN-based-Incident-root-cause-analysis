"""Temporal directed edge-aware GAT (TD-GAT) root-cause ranker.

Architecture (docs/design §6):

    X [N, T=60, F] values + masks -> shared GRU(64) -> Linear(128)
    -> 2 directed edge-aware attention layers (separate caller/callee weights,
       residual + LayerNorm) -> MLP 128->64->1 -> per-graph softmax.

The shared GRU sees no service identity, so the model cannot memorize IDs.
For relation r in {in (callers), out (callees)} and neighbour j of node i:

    s_ij^r = a_r^T LeakyReLU(W_r h_i + U_r h_j + B_r e_ij)
    m_i^r  = sum_j softmax_j(s_ij^r) (V_r h_j + C_r e_ij)

Implemented in plain PyTorch (scatter via index_add) so PyTorch Geometric is
optional. Attention weights are not causal evidence.
"""

from __future__ import annotations

import torch
from torch import Tensor, nn
import torch.nn.functional as F


def segment_softmax(scores: Tensor, index: Tensor, num_segments: int) -> Tensor:
    """Softmax of `scores` [E] within groups given by `index` [E]."""
    if scores.numel() == 0:
        return scores
    seg_max = torch.full((num_segments,), float("-inf"), device=scores.device, dtype=scores.dtype)
    seg_max = seg_max.scatter_reduce(0, index, scores, reduce="amax", include_self=True)
    exp = torch.exp(scores - seg_max[index])
    denom = torch.zeros(num_segments, device=scores.device, dtype=scores.dtype).index_add_(0, index, exp)
    return exp / denom[index].clamp_min(1e-12)


class DirectedEdgeAttention(nn.Module):
    """One edge-aware attention layer over caller and callee neighbourhoods."""

    def __init__(self, dim: int, edge_dim: int) -> None:
        super().__init__()
        self.rel = nn.ModuleDict({r: _Relation(dim, edge_dim) for r in ("in", "out")})
        self.self_proj = nn.Linear(dim, dim)
        self.norm = nn.LayerNorm(dim)

    def forward(self, h: Tensor, edge_index: Tensor, edge_attr: Tensor) -> Tensor:
        src, dst = edge_index  # caller -> callee
        n = h.size(0)
        # "in": a callee aggregates from its callers; "out": a caller from its callees.
        m_in = self.rel["in"](h, target=dst, neigh=src, edge_attr=edge_attr, n=n)
        m_out = self.rel["out"](h, target=src, neigh=dst, edge_attr=edge_attr, n=n)
        return self.norm(h + F.elu(self.self_proj(h) + m_in + m_out))


class _Relation(nn.Module):
    def __init__(self, dim: int, edge_dim: int) -> None:
        super().__init__()
        self.W = nn.Linear(dim, dim, bias=False)
        self.U = nn.Linear(dim, dim, bias=False)
        self.B = nn.Linear(edge_dim, dim, bias=False)
        self.a = nn.Linear(dim, 1, bias=False)
        self.V = nn.Linear(dim, dim, bias=False)
        self.C = nn.Linear(edge_dim, dim, bias=False)

    def forward(self, h: Tensor, target: Tensor, neigh: Tensor, edge_attr: Tensor, n: int) -> Tensor:
        if target.numel() == 0:
            return torch.zeros_like(h)
        s = self.a(F.leaky_relu(self.W(h)[target] + self.U(h)[neigh] + self.B(edge_attr), 0.2)).squeeze(-1)
        alpha = segment_softmax(s, target, n)
        msg = alpha.unsqueeze(-1) * (self.V(h)[neigh] + self.C(edge_attr))
        return torch.zeros_like(h).index_add_(0, target, msg)


class TDGAT(nn.Module):
    """Scores every node of one graph; use `rank_probabilities` for p_i."""

    def __init__(self, node_features: int = 24, edge_features: int = 10,
                 gru_hidden: int = 64, hidden: int = 128, layers: int = 2) -> None:
        super().__init__()
        # Values and masks are concatenated: 2F inputs per time step.
        self.gru = nn.GRU(2 * node_features, gru_hidden, batch_first=True)
        self.proj = nn.Linear(gru_hidden, hidden)
        edge_in = 2 * edge_features
        self.layers = nn.ModuleList(DirectedEdgeAttention(hidden, edge_in) for _ in range(layers))
        self.head = nn.Sequential(nn.Linear(hidden, 64), nn.ReLU(), nn.Linear(64, 1))

    def forward(self, x: Tensor, x_mask: Tensor, edge_index: Tensor,
                edge_attr: Tensor, edge_mask: Tensor) -> Tensor:
        """x, x_mask: [N, T, F]; edge_index: [2, E]; edge_attr, edge_mask: [E, Fe].

        Returns raw scores [N]. Masked values must already be zero-filled.
        """
        _, h_n = self.gru(torch.cat([x * x_mask, x_mask], dim=-1))
        h = F.elu(self.proj(h_n[-1]))
        e = torch.cat([edge_attr * edge_mask, edge_mask], dim=-1)
        for layer in self.layers:
            h = layer(h, edge_index, e)
        return self.head(h).squeeze(-1)


def rank_probabilities(scores: Tensor, temperature: float = 1.0) -> Tensor:
    """Per-graph softmax, with a held-out calibration temperature."""
    return torch.softmax(scores / temperature, dim=0)


def root_cause_loss(scores: Tensor, true_index: int) -> Tensor:
    """L_root = -log p_true, normalised within the graph (not the batch)."""
    return -torch.log_softmax(scores, dim=0)[true_index]
