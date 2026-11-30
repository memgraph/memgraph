Feature: Dynamic labels

    Scenario: CREATE with a dynamic label
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (n {n: 'a'}) CREATE (m:$(n.l)) RETURN m:A AS t, size(labels(m)) AS s
            """
        Then the result should be:
            | t    | s |
            | true | 1 |

    Scenario: CREATE with a static label and a dynamic list
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            WITH ['X', 'Y'] AS x CREATE (m:Z:$(x)) RETURN m:X AND m:Y AND m:Z AS t, size(labels(m)) AS s
            """
        Then the result should be:
            | t    | s |
            | true | 3 |

    Scenario: CREATE with $all
        Given an empty graph
        When executing query:
            """
            WITH 'P' AS p CREATE (m:$(p):$all(['Q'])) RETURN m:P AND m:Q AS t, size(labels(m)) AS s
            """
        Then the result should be:
            | t    | s |
            | true | 2 |

    Scenario: CREATE refuses $any
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            CREATE (m:$any(['X'])) RETURN 1 AS x
            """
        # The error text is asserted in a unit test.
        Then an error should be raised

    Scenario: CREATE cannot read the node it creates
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            CREATE (m:$(m.x)) RETURN 1 AS x
            """
        # The error text is asserted in a unit test.
        Then an error should be raised

    Scenario: CREATE with a label from a pattern comprehension
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (a {n: 'a'}) CREATE (:P)-[:R]->(m:$([(a)-->(x) | x.l])) RETURN labels(m) AS l
            """
        Then the result should be:
            | l     |
            | ['B'] |

    Scenario: CREATE inside FOREACH with a label from a pattern comprehension
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (a {n: 'a'}) FOREACH (i IN [1, 2] | CREATE (:$([(a)-->(x) | x.l + toString(i)]))) WITH DISTINCT a
            MATCH (m) WHERE m:B1 OR m:B2 RETURN labels(m) AS l ORDER BY l
            """
        Then the result should be:
            | l      |
            | ['B1'] |
            | ['B2'] |

    Scenario: SET a chain of dynamic labels
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (n {n: 'a'}) SET n:$('X'):$(['Y', 'Z']) RETURN n:X AND n:Y AND n:Z AS t, size(labels(n)) AS s
            """
        Then the result should be:
            | t    | s |
            | true | 4 |

    Scenario: SET a dynamic label inside FOREACH
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (n {n: 'c'}) FOREACH (x IN ['P', 'Q'] | SET n:$(x)) RETURN n:P AND n:Q AS t
            """
        Then the result should be:
            | t    |
            | true |

    Scenario: REMOVE a dynamic label
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (n {n: 'ab'}) REMOVE n:$('A') RETURN n:A AS a, n:B AS b
            """
        Then the result should be:
            | a     | b    |
            | false | true |

    Scenario: REMOVE an absent dynamic label
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (n {n: 'ab'}) REMOVE n:$('Z') RETURN n:A AS a, n:B AS b
            """
        Then the result should be:
            | a    | b    |
            | true | true |

    Scenario: SET a null label on a null node does nothing
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, null AS k SET n:$(k) RETURN n IS NULL AS z
            """
        Then the result should be:
            | z    |
            | true |

    Scenario: REMOVE a null label from a null node does nothing
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, null AS k REMOVE n:$(k) RETURN n IS NULL AS z
            """
        Then the result should be:
            | z    |
            | true |

    Scenario: SET a non-string label on a null node is an error
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        And parameters are:
            | k | 42 |
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, $k AS k SET n:$(k) RETURN n IS NULL AS z
            """
        # The error text is asserted in a unit test.
        Then an error should be raised

    Scenario: SET an empty label on a null node does nothing
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            OPTIONAL MATCH (n:Nope) WITH n, '' AS k SET n:$(k) RETURN n IS NULL AS z
            """
        Then the result should be:
            | z    |
            | true |

    Scenario: SET a null label on a node is an error
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (n {n: 'a'}) WITH n, null AS k SET n:$(k) RETURN n.n AS v
            """
        # The error text is asserted in a unit test.
        Then an error should be raised

    Scenario: SET an empty label is an error
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (n {n: 'a'}) WITH n, '' AS k SET n:$(k) RETURN n.n AS v
            """
        # The error text is asserted in a unit test.
        Then an error should be raised

    Scenario: SET refuses $any
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (n {n: 'a'}) SET n:$any(['X']) RETURN n.n AS v
            """
        # A syntax error: SET takes no `$any`; the visitor test pins it.
        Then an error should be raised

    Scenario: $any and $all stay parameter names
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'A'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'C'}), (:C {n: 'c'})
            """
        And parameters are:
            | any | 1 |
            | all | 2 |
        When executing query:
            """
            RETURN $any AS a, $all AS b
            """
        Then the result should be:
            | a | b |
            | 1 | 2 |
