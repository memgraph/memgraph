Feature: Index count estimate
    # 1000 entries is past the exact walk of small indexes, so a 1-row endpoint is counted from a sample.

    Background:
        Given an empty graph
        And having executed:
            """
            UNWIND range(0, 999) AS i CREATE (:S {id: i}), (:T {x: i % 25, y: i / 25})
            """
        And having executed:
            """
            MATCH (x:S), (y:S) WHERE y.id = x.id + 1 CREATE (x)-[:E]->(y)
            """
        And having executed:
            """
            MATCH (s:S {id: 0}) CREATE (:A {id: 1})-[:E]->(s)
            """
        And with new index :A(id)
        And with new index :S(id)
        And with new index :T(x, y)

    Scenario: A shortest path to a 1-row point endpoint searches from both ends
        When executing query:
            """
            EXPLAIN MATCH p = (a:A {id: 1})-[*BFS]->(b:S {id: 5}) RETURN size(p)
            """
        Then the result should be:
            | QUERY PLAN                              |
            | ' * Produce {size(p)}'                  |
            | ' * ConstructNamedPath'                 |
            | ' * STShortestPath (a)-[anon1]->(b)'    |
            | ' * ScanAllByLabelProperties (b :S {id})' |
            | ' * ScanAllByLabelProperties (a :A {id})' |
            | ' * Once'                               |

    Scenario: A shortest path to an endpoint in a short IN list searches from both ends
        When executing query:
            """
            EXPLAIN MATCH p = (a:A {id: 1})-[*BFS]->(b:S) WHERE b.id IN [5, 6] RETURN size(p)
            """
        Then the result should be:
            | QUERY PLAN                              |
            | ' * Produce {size(p)}'                  |
            | ' * ConstructNamedPath'                 |
            | ' * STShortestPath (a)-[anon1]->(b)'    |
            | ' * ScanAllByLabelProperties (b :S {id})' |
            | ' * Unwind'                             |
            | ' * ScanAllByLabelProperties (a :A {id})' |
            | ' * Once'                               |

    Scenario: A shortest path to an endpoint in two IN slots of a composite index searches from both ends
        When executing query:
            """
            EXPLAIN MATCH p = (a:A {id: 1})-[*BFS]->(b:T) WHERE b.x IN [1, 2] AND b.y IN [3, 4] RETURN size(p)
            """
        Then the result should be:
            | QUERY PLAN                                 |
            | ' * Produce {size(p)}'                     |
            | ' * ConstructNamedPath'                    |
            | ' * STShortestPath (a)-[anon1]->(b)'       |
            | ' * ScanAllByLabelProperties (b :T {x, y})' |
            | ' * Unwind'                                |
            | ' * Unwind'                                |
            | ' * ScanAllByLabelProperties (a :A {id})'  |
            | ' * Once'                                  |

    # `b.x >= 0` holds all 3000 entries, past the sample stop: the IN list is one sampled walk of that range.
    Scenario: A shortest path to an endpoint in an IN list after a range slot searches from both ends
        Given having executed:
            """
            UNWIND range(0, 2999) AS i CREATE (:U {x: i % 30, y: i})
            """
        And with new index :U(x, y)
        When executing query:
            """
            EXPLAIN MATCH p = (a:A {id: 1})-[*BFS]->(b:U) WHERE b.x >= 0 AND b.y IN [5, 6] RETURN size(p)
            """
        Then the result should be:
            | QUERY PLAN                                 |
            | ' * Produce {size(p)}'                     |
            | ' * ConstructNamedPath'                    |
            | ' * STShortestPath (a)-[anon1]->(b)'       |
            | ' * ScanAllByLabelProperties (b :U {x, y})' |
            | ' * Unwind'                                |
            | ' * ScanAllByLabelProperties (a :A {id})'  |
            | ' * Once'                                  |
