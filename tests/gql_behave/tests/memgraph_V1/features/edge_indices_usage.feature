Feature: Edge Indices Usage
    Scenario: Scan all by edge type and property equality:
        Given an empty graph
        And with new edge type index :E(p)
        And having executed
            """
            CREATE ()-[:E {p: 1}]->(), ()-[:E {p: 2}]->(), ()-[:E {p: 2}]->(), ()-[:F {p: 2}]->()
            """
        When executing query:
            """
            MATCH ()-[e:E {p: 2}]->() RETURN count(e) AS result
            """
        Then the result should be:
            | result |
            | 2      |

    Scenario: Scan all by edge property range:
        Given an empty graph
        And with new edge index :(p)
        And having executed
            """
            CREATE ()-[:E {p: 10}]->(), ()-[:E {p: 20}]->(), ()-[:F {p: 30}]->()
            """
        When executing query:
            """
            MATCH ()-[e]->() WHERE e.p > 15 RETURN count(e) AS result
            """
        Then the result should be:
            | result |
            | 2      |

    Scenario: Scan all by edge type and property range:
        Given an empty graph
        And with new edge type index :E(p)
        And having executed
            """
            CREATE ()-[:E {p: 10}]->(), ()-[:E {p: 20}]->(), ()-[:F {p: 20}]->()
            """
        When executing query:
            """
            MATCH ()-[e:E]->() WHERE e.p >= 15 RETURN count(e) AS result
            """
        Then the result should be:
            | result |
            | 1      |

    Scenario: An edge-type index does not rebind a node bound by WITH at the pattern's end
        Given an empty graph
        And with new edge type index :SEQUEL
        And having executed
            """
            CREATE (:M {title: 'Matrix'})-[:SEQUEL]->(:M {title: 'JW'}), (:M {title: 'Lone'})
            """
        When executing query:
            """
            MATCH (m:M) WITH m
            MATCH (s)-[:SEQUEL]->(m)
            RETURN m.title AS m, s.title AS s
            """
        Then the result should be:
            | m    | s        |
            | 'JW' | 'Matrix' |

    Scenario: An edge-type index keeps a self-loop pattern to self-loops
        Given an empty graph
        And with new edge type index :T
        And having executed
            """
            CREATE (:A)-[:T]->(:B), (c:C)-[:T]->(c)
            """
        When executing query:
            """
            MATCH (a)-[:T]->(a) RETURN labels(a) AS l
            """
        Then the result should be:
            | l     |
            | ['C'] |

    Scenario: An edge-type index exists for an edge directly under a hash join
        Given an empty graph
        And with new edge type index :R
        And having executed
            """
            CREATE (:A {v: 1})-[:R {k: 1}]->(:B {v: 1}), (:A {v: 2})-[:R {k: 5}]->(:B {v: 5}), (:A {v: 9})-[:R {k: 9}]->(:B {v: 9}),
                   (:C {v: 1}), (:C {v: 2}), (:C {v: 9})
            """
        When executing query:
            """
            MATCH (c:C), (a)-[r:R]->(b) WHERE b.v = c.v RETURN count(*) AS result
            """
        Then the result should be:
            | result |
            | 2      |

    Scenario: An edge property index matches the only filter under a hash join
        Given an empty graph
        And with new edge type index :R(k)
        And having executed
            """
            CREATE (:A {v: 1})-[:R {k: 1}]->(:B {v: 1}), (:A {v: 2})-[:R {k: 5}]->(:B {v: 5}), (:A {v: 9})-[:R {k: 9}]->(:B {v: 9}),
                   (:C {v: 1}), (:C {v: 2}), (:C {v: 9})
            """
        When executing query:
            """
            MATCH (c:C), (a)-[r:R]->(b) WHERE b.v = c.v AND r.k = 1 RETURN count(*) AS result
            """
        Then the result should be:
            | result |
            | 1      |

    Scenario: An edge property filter under a hash join reads the end node of the same edge
        Given an empty graph
        And with new edge type index :R(k)
        And having executed
            """
            CREATE (:A {v: 1})-[:R {k: 1}]->(:B {v: 1}), (:A {v: 2})-[:R {k: 5}]->(:B {v: 5}), (:A {v: 9})-[:R {k: 9}]->(:B {v: 9}),
                   (:C {v: 1}), (:C {v: 2}), (:C {v: 9})
            """
        When executing query:
            """
            MATCH (c:C), (a)-[r:R]->(b) WHERE a.v = c.v AND r.k = b.v RETURN count(*) AS result
            """
        Then the result should be:
            | result |
            | 3      |

    Scenario: An edge-type index exists for an edge directly under a hash join in EXISTS
        Given an empty graph
        And with new edge type index :R
        And having executed
            """
            CREATE (:A {v: 1})-[:R {k: 1}]->(:B {v: 1}), (:A {v: 2})-[:R {k: 5}]->(:B {v: 5}), (:A {v: 9})-[:R {k: 9}]->(:B {v: 9}),
                   (:C {v: 1}), (:C {v: 2}), (:C {v: 9})
            """
        When executing query:
            """
            MATCH (q:C) WHERE EXISTS { MATCH (c:C), (a)-[r:R]->(b) WHERE b.v = c.v AND a.v = q.v } RETURN count(q) AS result
            """
        Then the result should be:
            | result |
            | 2      |

    Scenario: An edge property index serves a hash join side whose filter keeps another condition
        Given an empty graph
        And with new edge type index :R(k)
        When executing query:
            """
            EXPLAIN MATCH (c:C), (a)-[r:R]->(b) WHERE b.v = c.v AND r.k = 1 AND b.i > 0 RETURN c, r
            """
        Then the result should be, in order:
            | QUERY PLAN                                           |
            | ' * Produce {c, r}'                                  |
            | ' * HashJoin {c : a, b, r}'                          |
            | ' \|\ '                                              |
            | ' \| * Filter {b.i}'                                 |
            | ' \| * ScanAllByEdgeTypeProperty (a)-[r:R {k}]->(b)' |
            | ' \| * Once'                                         |
            | ' * Filter (c :C)'                                   |
            | ' * ScanAll (c)'                                     |
            | ' * Once'                                            |
