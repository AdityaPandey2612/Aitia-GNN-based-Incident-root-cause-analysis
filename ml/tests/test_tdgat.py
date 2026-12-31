import pytest

torch = pytest.importorskip("torch")

from sentinel_ml.models.tdgat import TDGAT, rank_probabilities, root_cause_loss, segment_softmax  # noqa: E402


def test_segment_softmax_normalises_per_group():
    s = torch.tensor([1.0, 2.0, 3.0, 0.5])
    idx = torch.tensor([0, 0, 1, 1])
    out = segment_softmax(s, idx, 2)
    assert torch.allclose(out[:2].sum(), torch.tensor(1.0))
    assert torch.allclose(out[2:].sum(), torch.tensor(1.0))


def test_forward_shapes_and_training_step():
    torch.manual_seed(0)
    n, t, f, fe = 5, 60, 24, 10
    model = TDGAT(node_features=f, edge_features=fe)
    x, xm = torch.randn(n, t, f), torch.ones(n, t, f)
    ei = torch.tensor([[0, 0, 1, 1, 3], [1, 2, 3, 4, 4]])
    ea, em = torch.randn(ei.size(1), fe), torch.ones(ei.size(1), fe)
    scores = model(x, xm, ei, ea, em)
    assert scores.shape == (n,)
    p = rank_probabilities(scores)
    assert torch.allclose(p.sum(), torch.tensor(1.0), atol=1e-5)
    loss = root_cause_loss(scores, 4)
    loss.backward()
    assert all(par.grad is not None for par in model.parameters() if par.requires_grad)


def test_no_edges():
    model = TDGAT()
    scores = model(torch.zeros(3, 60, 24), torch.zeros(3, 60, 24),
                   torch.zeros(2, 0, dtype=torch.long), torch.zeros(0, 10), torch.zeros(0, 10))
    assert scores.shape == (3,)
