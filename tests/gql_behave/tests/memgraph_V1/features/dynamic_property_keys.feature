Feature: Dynamic property keys

    Scenario: SET n[key] from a variable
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
            MATCH (n:A) WITH n, 'q' AS k SET n[k] = $v RETURN n.q AS q
            """
        Then the result should be:
            | q |
            | 1 |

    Scenario: SET n[key] from a literal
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
            MATCH (n:A) SET n['q'] = $v RETURN n.q AS q
            """
        Then the result should be:
            | q |
            | 1 |

    Scenario: SET n[key] from a parameter
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | k | 'q' |
        When executing query:
            """
            MATCH (n:A) SET n[$k] = 1 RETURN n.q AS q
            """
        Then the result should be:
            | q |
            | 1 |

    Scenario: SET n[key] with a key read from the node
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
            MATCH (n:A) SET n[n.l] = $v RETURN n.A AS a
            """
        Then the result should be:
            | a |
            | 1 |

    Scenario: A later SET item reads the property an earlier n[key] wrote
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | v | 5 |
        When executing query:
            """
            MATCH (n:A) WITH n, 'a' AS k SET n[k] = $v, n.b = n[k] + 1 RETURN n.b AS b
            """
        Then the result should be:
            | b |
            | 6 |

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

    Scenario: SET a map member's property
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | v | 2 |
        When executing query:
            """
            MATCH (n:A) WITH {m: n} AS mp SET mp.m['q'] = $v RETURN mp.m.q AS q
            """
        Then the result should be:
            | q |
            | 2 |

    Scenario: SET a subscripted map member's property
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | v | 3 |
        When executing query:
            """
            MATCH (n:A) WITH {m: n} AS mp SET mp['m']['q'] = $v RETURN mp.m.q AS q
            """
        Then the result should be:
            | q |
            | 3 |

    Scenario: SET a parenthesised subject's property
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | v | 4 |
        When executing query:
            """
            MATCH (n:A) SET (n)['q'] = $v RETURN n.q AS q
            """
        Then the result should be:
            | q |
            | 4 |

    Scenario: SET a function result's property
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | v | 5 |
        When executing query:
            """
            MATCH (n:A) SET head([n])['q'] = $v RETURN n.q AS q
            """
        Then the result should be:
            | q |
            | 5 |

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

    Scenario: SET n[key] per input row
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) UNWIND ['p', 'q'] AS k SET n[k] = k WITH DISTINCT n RETURN n.p AS p, n.q AS q
            """
        Then the result should be:
            | p   | q   |
            | 'p' | 'q' |

    Scenario: SET n[key] inside FOREACH
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) FOREACH (k IN ['p', 'q'] | SET n[k] = k) RETURN n.p AS p, n.q AS q
            """
        Then the result should be:
            | p   | q   |
            | 'p' | 'q' |

    Scenario: SET n[key] in MERGE ON MATCH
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
            MERGE (n:A {n: 'a'}) ON MATCH SET n['m'] = $v RETURN n.m AS m
            """
        Then the result should be:
            | m |
            | 1 |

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

    Scenario: Two queries that differ only in the literal key share a cached plan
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

    Scenario: SET n[key] on a null node does nothing
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, 'q' AS k SET n[k] = 1 RETURN n IS NULL AS z
            """
        Then the result should be:
            | z    |
            | true |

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

    Scenario: REMOVE n[key] from a variable
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) WITH n, 'l' AS k REMOVE n[k] RETURN n.l AS l
            """
        Then the result should be:
            | l    |
            | null |

    Scenario: REMOVE a key no element ever had
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) REMOVE n['neverStoredKey'] RETURN n.n AS v, n.l AS l
            """
        Then the result should be:
            | v   | l   |
            | 'a' | 'A' |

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

    Scenario: REMOVE a list element's property by key
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})
            """
        When executing query:
            """
            MATCH (n:A) WITH [n] AS ns REMOVE ns[0]['l'] RETURN ns[0].l AS l, ns[0].n AS v
            """
        Then the result should be:
            | l    | v   |
            | null | 'a' |

    Scenario: REMOVE n[key] on a null node does nothing
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, 'q' AS k REMOVE n[k] RETURN n IS NULL AS z
            """
        Then the result should be:
            | z    |
            | true |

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

    Scenario: A non-string key is an error
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | k | 1 |
        When executing query:
            """
            MATCH (n:A) WITH n, $k AS k SET n[k] = 1 RETURN n.n AS v
            """
        # The error text is asserted in tests/unit/interpreter.cpp.
        Then an error should be raised

    Scenario: A null key is an error
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) WITH n, null AS k SET n[k] = 1 RETURN n.n AS v
            """
        # The error text is asserted in tests/unit/interpreter.cpp.
        Then an error should be raised

    Scenario: A null key is an error even on a null node
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, null AS k SET n[k] = 1 RETURN n IS NULL AS z
            """
        # The error text is asserted in tests/unit/interpreter.cpp.
        Then an error should be raised

    Scenario: A null key in REMOVE is an error
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) WITH n, null AS k REMOVE n[k] RETURN n.n AS v
            """
        # The error text is asserted in tests/unit/interpreter.cpp.
        Then an error should be raised

    Scenario: A map subject is an error
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            WITH {x: 1} AS mp SET mp['q'] = 1 RETURN 1 AS x
            """
        # The error text is asserted in tests/unit/interpreter.cpp.
        Then an error should be raised

    Scenario: A slice is not a property
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            MATCH (n:A) SET n[0..1] = 1 RETURN 1 AS x
            """
        # The error text is asserted in tests/unit/cypher_main_visitor.cpp (DynamicPropertyKeyRefusals).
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

    Scenario: A non-string key on a null node is an error
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        And parameters are:
            | k | 42 |
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, $k AS k SET n[k] = 1 RETURN n IS NULL AS z
            """
        # The error text is asserted in tests/unit/interpreter.cpp.
        Then an error should be raised

    Scenario: REMOVE with a null key on a null node is an error
        # Pre-flight: new
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A', a: 1})-[:R {w: 1}]->(:B {n: 'b'})
            """
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, null AS k REMOVE n[k] RETURN n IS NULL AS z
            """
        # The error text is asserted in tests/unit/interpreter.cpp.
        Then an error should be raised
