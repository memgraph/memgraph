import ast
from typing import List


def parse_feature_vector(features: str) -> List[float]:
    """Parse a node feature property that was stored as a string.

    The value is graph data that any client able to write a property controls, so it must never
    reach eval(): literal_eval accepts only Python literals, and the result is constrained to a
    flat numeric vector before it is handed to tensor construction.
    """
    try:
        value = ast.literal_eval(features)
    except (ValueError, SyntaxError) as error:
        raise ValueError(f"Node feature property is not a list of numbers: {error}") from error

    if not isinstance(value, (list, tuple)) or not all(isinstance(x, (int, float)) for x in value):
        raise ValueError("Node feature property must be a list of numbers.")

    return list(value)
