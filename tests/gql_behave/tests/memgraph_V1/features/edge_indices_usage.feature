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

    Scenario: An edge property filter under a hash join reads the edge's own end node
        Given an empty graph
        And with new edge type index :R(k)
        And having executed
            """
            CREATE (:A {v: 1})-[:R {k: 1}]->(:B {v: 1}), (:A {v: 2})-[:R {k: 5}]->(:B {v: 6}), (:A {v: 9})-[:R {k: 9}]->(:B {v: 9}),
                   (:C {v: 1}), (:C {v: 2}), (:C {v: 9})
            """
        When executing query:
            """
            MATCH (c:C), (a)-[r:R]->(b) WHERE a.v = c.v AND r.k = b.v RETURN count(*) AS result
            """
        Then the result should be:
            | result |
            | 2      |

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

    Scenario: An edge property index matches a filter below two nested hash joins and a cartesian product
        Given an empty graph
        And with new edge type index :R(k)
        And having executed
            """
            CREATE ({v: 1})-[:R {k: 1}]->({v: 1}), ({v: 2})-[:R {k: 5}]->({v: 5}),
                   (:X {v: 3}), (:C {v: 1}), (:C {v: 5}), (:D {v: 1}), (:D {v: 5})
            """
        When executing query:
            """
            MATCH (x:X), (a)-[r:R]->(b), (c:C), (d:D)
            WHERE r.k > x.v AND b.v = c.v AND a.v + c.v > 0 AND c.v = d.v
            RETURN count(*) AS result
            """
        Then the result should be:
            | result |
            | 1      |

    Scenario: An edge property index matches the only filter between two nested hash joins
        Given an empty graph
        And with new edge type index :R(k)
        And having executed
            """
            CREATE ({v: 1})-[:R {k: 1}]->({v: 1}), ({v: 2})-[:R {k: 5}]->({v: 5}), ({v: 9})-[:R {k: 9}]->({v: 9}),
                   (:C {v: 1}), (:C {v: 5}), (:C {v: 9}), (:D {v: 1}), (:D {v: 5}), (:Q {v: 1}), (:Q {v: 5}), (:Q {v: 9})
            """
        When executing query:
            """
            MATCH (q:Q)
            RETURN q.v AS v, COUNT { MATCH (c:C), (a)-[r:R]->(b), (d:D) WHERE b.v = c.v AND r.k = q.v AND b.v > 0 AND d.v = c.v } AS result
            """
        Then the result should be:
            | v | result |
            | 1 | 1      |
            | 5 | 1      |
            | 9 | 0      |

    Scenario: An edge directly under a hash join is filtered by id
        Given an empty graph
        And having executed
            """
            CREATE ({v: 1})-[:R]->({v: 1}), ({v: 2})-[:R]->({v: 1}), (:C {v: 1})
            """
        When executing query:
            """
            MATCH ()-[e]->({v: 1}) WITH min(id(e)) AS i
            MATCH (c:C), (a)-[r]->(b) WHERE b.v = c.v AND id(r) = i
            RETURN count(*) AS result
            """
        Then the result should be:
            | result |
            | 1      |

    Scenario Outline: An edge index in an OPTIONAL MATCH whose filter reads an outer name
        Given an empty graph
        And with new edge type index <index>
        And having executed
            """
            CREATE (:A {v: 1})-[:R {k: 1}]->(:B {v: 1}), (:A {v: 2})-[:R {k: 2}]->(:B {v: 5}), (:N {v: 2}), (:N {v: 9})
            """
        When executing query:
            """
            MATCH (n:N) OPTIONAL MATCH (a)-[r:R]->(b) WHERE r.k = n.v RETURN n.v, b.v
            """
        Then the result should be:
            | n.v | b.v  |
            | 2   | 5    |
            | 9   | null |

        Examples:
            | index |
            | :R    |
            | :R(k) |

    Scenario: An edge index in an OPTIONAL MATCH whose filter reads an outer name and the edge's own end node
        Given an empty graph
        And with new edge type index :R(k)
        And having executed
            """
            CREATE (:A {v: 1})-[:R {k: 1}]->(:B {v: 1}), (:A {v: 2})-[:R {k: 2}]->(:B {v: 5}), (:N {v: 1}), (:N {v: 9})
            """
        When executing query:
            """
            MATCH (n:N) OPTIONAL MATCH (a)-[r:R]->(b) WHERE r.k = b.v AND r.k >= n.v RETURN n.v, b.v
            """
        Then the result should be:
            | n.v | b.v  |
            | 1   | 1    |
            | 9   | null |

    Scenario: An OPTIONAL MATCH expands from a bound node although a later hop has an edge index
        Given an empty graph
        And with new edge type index :S
        And having executed
            """
            UNWIND range(1, 20) AS i CREATE (:A) WITH count(*) AS n CREATE ()-[:S]->()
            """
        When executing query:
            """
            EXPLAIN MATCH (a:A) OPTIONAL MATCH (a)-[r:R]->(b)-[s:S]->(c) RETURN c
            """
        Then the result should be, in order:
            | QUERY PLAN                          |
            | ' * Produce {c}'                    |
            | ' * Optional'                       |
            | ' \|\ '                            |
            | ' \| * EdgeUniquenessFilter {r : s}' |
            | ' \| * Expand (b)-[s:S]->(c)'       |
            | ' \| * Expand (a)-[r:R]->(b)'       |
            | ' \| * Once'                        |
            | ' * Filter (a :A)'                  |
            | ' * ScanAll (a)'                    |
            | ' * Once'                           |

    Scenario Outline: An edge index in an OPTIONAL MATCH whose filter reads a name imported into CALL
        Given an empty graph
        And with new edge type index :T
        And having executed
            """
            CREATE (:L)-[:T {p: 1}]->(:L), (:L)-[:T {p: 2}]->(:L)
            """
        When executing query:
            """
            WITH 1 AS v CALL <import> { MATCH (a) OPTIONAL MATCH ()-[e:T]->() WHERE e.p = v RETURN e } RETURN e.p AS p, count(*) AS c
            """
        Then the result should be:
            | p | c |
            | 1 | 4 |

        Examples:
            | import |
            | (v)    |
            | (*)    |

    Scenario Outline: An edge scan does not match a relationship that an earlier pattern of the MATCH matched
        Given an empty graph
        And with new edge type index <index>
        And having executed
            """
            CREATE (:N)-[:R {k: 1}]->(:A)-[:R {k: 2}]->(:B)
            """
        When executing query:
            """
            MATCH (n:N) <match> (n)-[r:R]->(a), (c)-[s<type>]->(d) WHERE <filter> RETURN r.k, s.k
            """
        Then the result should be:
            | r.k | s.k |
            | 1   | 2   |

        Examples:
            | index | match          | type | filter                      |
            | :R    | WITH n MATCH   | :R   | true                        |
            | :R    | OPTIONAL MATCH | :R   | true                        |
            | :R(k) | WITH n MATCH   | :R   | s.k > 0                     |
            | :S    | WITH n MATCH   |      | id(s) IN [id(r), id(r) + 1] |
