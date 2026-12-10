Feature: Property index count estimate
    # 10 000 int u, then 20 000 string u, which sort below every number, on one global property index.

    Background:
        Given an empty graph
        And having executed:
            """
            CREATE GLOBAL INDEX ON :(u)
            """
        And having executed:
            """
            UNWIND range(0, 9999) AS i CREATE (:V {u: i})
            """
        And having executed:
            """
            UNWIND range(0, 19999) AS i CREATE (:V {u: 's' + toString(i)})
            """
        And having executed:
            """
            UNWIND range(0, 2999) AS i MATCH (a:V {u: i * 3}) CREATE (a)-[:E]->(:W)
            """

    Scenario: An upper-only range on a global property index starts the match
        When executing query:
            """
            EXPLAIN MATCH (a)-[:E]->(b:W) WHERE a.u < 1000 RETURN b
            """
        Then the result should be:
            | QUERY PLAN                            |
            | ' * Produce {b}'                      |
            | ' * Filter (b :W)'                    |
            | ' * Expand (a)-[anon1:E]->(b)'        |
            | ' * ScanAllByVertexProperty (a {u})'  |
            | ' * Once'                             |

    Scenario: A one-sided range on a global property index picks the two-sided shortest path
        When executing query:
            """
            EXPLAIN MATCH p = (a {u: 1})-[*BFS]->(b) WHERE b.u < 5 RETURN size(p)
            """
        Then the result should be:
            | QUERY PLAN                            |
            | ' * Produce {size(p)}'                |
            | ' * ConstructNamedPath'               |
            | ' * STShortestPath (a)-[anon1]->(b)'  |
            | ' * ScanAllByVertexProperty (b {u})'  |
            | ' * ScanAllByVertexProperty (a {u})'  |
            | ' * Once'                             |
