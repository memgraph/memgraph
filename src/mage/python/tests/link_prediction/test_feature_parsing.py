import ast
from pathlib import Path

import pytest
from mage.node_features import parse_feature_vector

LINK_PREDICTION_MODULE = Path(__file__).parents[2] / "link_prediction.py"


def claim_execution():
    raise AssertionError("A feature property was executed instead of parsed")


@pytest.mark.parametrize(
    "features,expected",
    [
        ("[1.0, 2.5, 3.5]", [1.0, 2.5, 3.5]),
        ("[1, 2, 3]", [1, 2, 3]),
        ("[-1.5, 0, 1e3]", [-1.5, 0, 1e3]),
        ("(1.0, 2.0)", [1.0, 2.0]),
        ("[]", []),
    ],
)
def test_numeric_list_literals_are_parsed(features, expected):
    assert parse_feature_vector(features) == expected


def test_a_feature_property_cannot_reach_the_filesystem(tmp_path):
    """A rejected feature property must not have run: an exception after the damage is no defence."""
    marker = tmp_path / "executed"
    payload = f"[open({str(marker)!r}, 'w').write('1')]"

    with pytest.raises(ValueError):
        parse_feature_vector(payload)

    assert not marker.exists()


@pytest.mark.parametrize(
    "features",
    [
        "[claim_execution()]",
        "[__import__('os').getpid()]",
        "exec('raise SystemExit')",
        "[x for x in ().__class__.__bases__]",
        "[1].__class__",
    ],
)
def test_code_in_a_feature_property_is_rejected(features):
    with pytest.raises(ValueError):
        parse_feature_vector(features)


@pytest.mark.parametrize(
    "features",
    [
        "['a', 'b']",
        "[[1, 2], [3, 4]]",
        "{'a': 1}",
        "1.0",
        "[1, None]",
        "not a literal at all",
    ],
)
def test_anything_but_a_flat_numeric_vector_is_rejected(features):
    with pytest.raises(ValueError):
        parse_feature_vector(features)


def test_link_prediction_never_calls_eval():
    """Feature properties are graph data, so the module that reads them must not evaluate them."""
    tree = ast.parse(LINK_PREDICTION_MODULE.read_text())
    called = {node.func.id for node in ast.walk(tree) if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)}

    assert "eval" not in called
    assert "exec" not in called
