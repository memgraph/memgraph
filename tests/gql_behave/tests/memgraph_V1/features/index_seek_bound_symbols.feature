Feature: Index seeks read only bound symbols

    Background:
        Given an empty graph
        And having executed
            """
            CREATE (:N {v: 1}), (:N {v: 9}),
                   (:A {v: 1})-[r1:R {k: 1}]->(b1:B {v: 1}),
                   (:A {v: 2})-[r2:R {k: 2}]->(b2:B {v: 5}),
                   (:A {v: 9})-[r3:R {k: 3}]->(b3:B {v: 9})
            SET b1.e = id(r1), b2.e = id(r2), b3.e = id(r3)
            """

    Scenario: An edge seek does not read the end node that it writes
        Given with new edge type index :R(k)
        When executing query:
            """
            MATCH (a)-[r:R]->(b) WHERE r.k = b.v RETURN r.k, b.v
            """
        Then the result should be:
            | r.k | b.v |
            | 1   | 1   |

    Scenario: A global edge index seek does not read an end node that it writes
        Given with new edge index :(k)
        When executing query:
            """
            MATCH (a)-[r]->(b) WHERE r.k = b.v RETURN r.k
            """
        Then the result should be:
            | r.k |
            | 1   |

    Scenario: An edge id seek does not read an end node that it writes
        When executing query:
            """
            MATCH (a)-[r]->(b) WHERE id(r) = b.e RETURN r.k
            """
        Then the result should be:
            | r.k |
            | 1   |
            | 2   |
            | 3   |

    Scenario: An edge seek below a hash join does not read an end node that it writes
        Given with new edge type index :R(k)
        When executing query:
            """
            MATCH (a)-[r:R]->(b), (c:N), (d:N) WHERE r.k = b.v AND a.v + b.v > 0 AND b.v = c.v RETURN r.k, c.v, d.v
            """
        Then the result should be:
            | r.k | c.v | d.v |
            | 1   | 1   | 1   |
            | 1   | 1   | 9   |
