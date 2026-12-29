#
# Use of this software is governed by the Business Source License
# included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
# License, and you may not use this file except in compliance with the Business Source License.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0, included in the licenses/APL.txt.

import sys

import pytest
from common import connect, execute_and_fetch_all


def test_greedy_color_respects_directed_edges():
    cursor = connect().cursor()
    execute_and_fetch_all(
        cursor,
        """
        CREATE (a:N {uid: 'a'}), (b:N {uid: 'b'}), (c:N {uid: 'c'}), (d:N {uid: 'd'}),
               (a)-[:E]->(b), (b)-[:E]->(c), (c)-[:E]->(d), (d)-[:E]->(a), (a)-[:E]->(c);
        """,
    )
    rows = execute_and_fetch_all(
        cursor,
        "CALL nxalg.greedy_color() YIELD node, color RETURN node.uid, color ORDER BY node.uid;",
    )
    colors = dict(rows)
    assert colors["a"] != colors["c"]


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
