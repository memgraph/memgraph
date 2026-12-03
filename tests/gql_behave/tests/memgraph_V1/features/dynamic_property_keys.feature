Feature: Dynamic property keys

    Scenario: SET a list element's property
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | v | 1 |
        When executing query:
            """
            MATCH (n:A) WITH [n] AS ns SET ns[0]['q'] = $v RETURN ns[0].q AS q
            """
        Then the result should be:
            | q |
            | 1 |

    Scenario: SET a relationship's property by key
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | v | 7 |
        When executing query:
            """
            MATCH ()-[r:R]->() SET r['w'] = $v RETURN r.w AS w
            """
        Then the result should be:
            | w |
            | 7 |

    Scenario: SET n[key] to null removes only that property
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) WITH n, 'a' AS k SET n[k] = null RETURN n.a AS a, n.n AS v
            """
        Then the result should be:
            | a    | v   |
            | null | 'a' |

    Scenario: Two queries that differ only in the literal key write their own keys
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And having executed:
            """
            MATCH (n:A) SET n['p'] = 1
            """
        And having executed:
            """
            MATCH (n:A) SET n['q'] = 2
            """
        When executing query:
            """
            MATCH (n:A) RETURN n.p AS p, n.q AS q
            """
        Then the result should be:
            | p | q |
            | 1 | 2 |

    Scenario: REMOVE n[key]
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) REMOVE n['l'] RETURN n.l AS l, n.n AS v
            """
        Then the result should be:
            | l    | v   |
            | null | 'a' |

    Scenario: REMOVE a relationship's property by key
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1, v: 2}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH ()-[r:R]->() REMOVE r['w'] RETURN r.w AS w, r.v AS v
            """
        Then the result should be:
            | w    | v |
            | null | 2 |

    Scenario: An empty key is an error
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) WITH n, '' AS k SET n[k] = 1 RETURN n.n AS v
            """
        # The error text is asserted in tests/unit/interpreter.cpp.
        Then an error should be raised

    Scenario: An empty key on a null node does nothing
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, '' AS k SET n[k] = 1 RETURN n IS NULL AS z
            """
        Then the result should be:
            | z    |
            | true |
