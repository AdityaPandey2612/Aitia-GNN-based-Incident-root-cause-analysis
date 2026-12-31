from types import SimpleNamespace as NS

import pytest

from sentinel_ml.serving.validate import Shape, ValidationError, validate_request

SHAPE = Shape(window_slots=2, node_features=3, edge_features=2)


def node(v=0.0):
    return NS(values=[v] * 6, mask=[True] * 6)


def test_valid_request():
    validate_request(SHAPE, [node(), node()], [NS(src=0, dst=1, values=[1.0, 2.0], mask=[True, True])])


@pytest.mark.parametrize(
    "nodes,edges",
    [
        ([], []),
        ([node(float("nan"))], []),
        ([node(), node()], [NS(src=0, dst=0, values=[1.0, 2.0], mask=[True, True])]),
        ([node(), node()], [NS(src=0, dst=5, values=[1.0, 2.0], mask=[True, True])]),
        ([NS(values=[0.0], mask=[True])], []),
    ],
)
def test_invalid_requests(nodes, edges):
    with pytest.raises(ValidationError):
        validate_request(SHAPE, nodes, edges)
