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

    Scenario: CREATE with a repeated name or an empty list
        Given an empty graph
        When executing query:
            """
            CREATE (a:$(['X', 'X'])), (b:Z:$([])) RETURN labels(a) AS a, labels(b) AS b
            """
        Then the result should be:
            | a     | b     |
            | ['X'] | ['Z'] |

    Scenario: CREATE with $all
        Given an empty graph
        When executing query:
            """
            WITH 'P' AS p CREATE (m:$(p):$all(['Q'])) RETURN m:P AND m:Q AS t, size(labels(m)) AS s
            """
        Then the result should be:
            | t    | s |
            | true | 2 |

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

    Scenario: SET and REMOVE a label from a pattern comprehension
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a'})-[:R]->(:B {l: 'X'})
            """
        When executing query:
            """
            MATCH (a:A) SET a:$([(a)-->(m) | m.l]) WITH a REMOVE a:$([(a)-->(m) | 'A']) RETURN labels(a) AS l
            """
        Then the result should be:
            | l     |
            | ['X'] |

    Scenario: MATCH a static and a dynamic label
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'B'}), (:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'A'}), (:C {n: 'c', l: 'C'})
            """
        When executing query:
            """
            WITH 'B' AS x MATCH (n:A:$(x)) RETURN n.n AS n
            """
        Then the result should be:
            | n    |
            | 'ab' |

    Scenario: MATCH with $any and a negated dynamic label
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'B'}), (:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'A'}), (:C {n: 'c', l: 'C'})
            """
        When executing query:
            """
            MATCH (n:$any(['A', 'C'])&!$('B')) RETURN n.n AS n
            """
        Then the result should be:
            | n   |
            | 'a' |
            | 'c' |

    Scenario: A dynamic label that reads its own node is tested per row
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'B'})-[:R]->(:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'A'}), (:C {n: 'c'})
            """
        When executing query:
            """
            MATCH (x:$(coalesce(x.l, 'C'))) WHERE x:$(coalesce(x.l, 'C')) RETURN x.n AS n
            """
        Then the result should be:
            | n    |
            | 'b'  |
            | 'ab' |
            | 'c'  |

    Scenario: A dynamic label reads a variable bound later in the same MATCH
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'B'}), (:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'A'}), (:C {n: 'c', l: 'C'})
            """
        When executing query:
            """
            MATCH (n:$(m.l)), (m {n: 'ab'}) RETURN n.n AS n
            """
        Then the result should be:
            | n    |
            | 'a'  |
            | 'ab' |

    Scenario: A dynamic label test in an IN list follows the row
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a'})
            """
        When executing query:
            """
            MATCH (n:A) UNWIND ['A', 'B', 'A', 'Q'] AS l RETURN l, true IN [n:$(l)] AS t
            """
        Then the result should be, in order:
            | l   | t     |
            | 'A' | true  |
            | 'B' | false |
            | 'A' | true  |
            | 'Q' | false |

    Scenario: ORDER BY a projected dynamic label test after an aggregation
        Given an empty graph
        And having executed:
            """
            CREATE (:A), (:A), (:B)
            """
        When executing query:
            """
            MATCH (n) WITH n, 'A' AS k RETURN n:$(k) AS t, count(*) AS c ORDER BY n:$(k)
            """
        Then the result should be, in order:
            | t     | c |
            | false | 1 |
            | true  | 2 |

    Scenario: EXISTS with a dynamic label that reads the outer node
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a', l: 'B'}), (:B {n: 'b', l: 'B'}), (:A:B {n: 'ab', l: 'A'}), (:C {n: 'c', l: 'C'})
            """
        When executing query:
            """
            MATCH (x) WHERE EXISTS { (x:$(x.l)) } RETURN x.n AS n
            """
        Then the result should be:
            | n    |
            | 'b'  |
            | 'ab' |
            | 'c'  |

    Scenario: MERGE with a dynamic label matches, then creates
        Given an empty graph
        And having executed:
            """
            CREATE (:A {n: 'a'})
            """
        When executing query:
            """
            UNWIND ['A', 'M', 'M'] AS l MERGE (n:$(l)) WITH DISTINCT n RETURN labels(n) AS l, n.n AS name ORDER BY name
            """
        Then the result should be, in order:
            | l     | name |
            | ['A'] | 'a'  |
            | ['M'] | null |
