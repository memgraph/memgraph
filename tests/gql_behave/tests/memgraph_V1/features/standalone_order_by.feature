Feature: Standalone ORDER BY, SKIP and LIMIT clauses

    Scenario: ORDER BY after WITH WHERE, then RETURN with LIMIT
        Given an empty graph
        And having executed:
            """
            CREATE (a:N {k: 1, g: 'a'}), (b:N {k: 2, g: 'b'}), (c:N {k: 3, g: 'a'}), (d:N {k: 4, g: 'b'}), (e:N {k: 5, g: 'a'}),
                   (:M {k: 9}), (e)-[:R]->(:M {k: 50}), (a)-[:R]->(:M {k: 10})
            """
        And parameters are:
            | lo | 1 |
        When executing query:
            """
            MATCH (n:N) WITH n, n.k AS k WHERE k > $lo ORDER BY k DESC RETURN n.k AS k LIMIT 1
            """
        Then the result should be, in order:
            | k |
            | 5 |

    Scenario: ORDER BY with SKIP and LIMIT after WITH WHERE
        Given an empty graph
        And having executed:
            """
            CREATE (a:N {k: 1, g: 'a'}), (b:N {k: 2, g: 'b'}), (c:N {k: 3, g: 'a'}), (d:N {k: 4, g: 'b'}), (e:N {k: 5, g: 'a'}),
                   (:M {k: 9}), (e)-[:R]->(:M {k: 50}), (a)-[:R]->(:M {k: 10})
            """
        And parameters are:
            | lo | 1 |
            | s  | 1 |
            | l  | 2 |
        When executing query:
            """
            MATCH (n:N) WITH n WHERE n.k > $lo ORDER BY n.k DESC SKIP $s LIMIT $l RETURN n.k AS k
            """
        Then the result should be, in order:
            | k |
            | 4 |
            | 3 |

    Scenario: SKIP and LIMIT after WITH WHERE
        Given an empty graph
        And parameters are:
            | xs | [3, 1, 4, 2] |
            | lo | 1            |
            | s  | 1            |
            | l  | 1            |
        When executing query:
            """
            UNWIND $xs AS a WITH a WHERE a > $lo SKIP $s LIMIT $l RETURN a
            """
        Then the result should be:
            | a |
            | 4 |

    Scenario: ORDER BY after MATCH WHERE sorts on a property the RETURN does not project (indexes :N(k))
        Given an empty graph
        And with new index :N(k)
        And having executed:
            """
            CREATE (a:N {k: 1, g: 'a'}), (b:N {k: 2, g: 'b'}), (c:N {k: 3, g: 'a'}), (d:N {k: 4, g: 'b'}), (e:N {k: 5, g: 'a'}),
                   (:M {k: 9}), (e)-[:R]->(:M {k: 50}), (a)-[:R]->(:M {k: 10})
            """
        And parameters are:
            | hi | 5 |
        When executing query:
            """
            MATCH (n:N) WHERE n.k < $hi ORDER BY n.k DESC LIMIT 1 RETURN n.g AS g
            """
        Then the result should be, in order:
            | g   |
            | 'b' |

    Scenario: ORDER BY and LIMIT before SET writes only the kept rows
        Given an empty graph
        And having executed:
            """
            CREATE (a:N {k: 1, g: 'a'}), (b:N {k: 2, g: 'b'}), (c:N {k: 3, g: 'a'}), (d:N {k: 4, g: 'b'}), (e:N {k: 5, g: 'a'}),
                   (:M {k: 9}), (e)-[:R]->(:M {k: 50}), (a)-[:R]->(:M {k: 10})
            """
        And parameters are:
            | l | 2 |
        When executing query:
            """
            MATCH (n:N) ORDER BY n.k DESC LIMIT $l SET n.top = true WITH count(*) AS w MATCH (m:N) WHERE m.top RETURN m.k AS k ORDER BY k
            """
        Then the result should be, in order:
            | k |
            | 4 |
            | 5 |

    Scenario: ORDER BY and LIMIT before a MATCH on the same variable
        Given an empty graph
        And having executed:
            """
            CREATE (a:N {k: 1, g: 'a'}), (b:N {k: 2, g: 'b'}), (c:N {k: 3, g: 'a'}), (d:N {k: 4, g: 'b'}), (e:N {k: 5, g: 'a'}),
                   (:M {k: 9}), (e)-[:R]->(:M {k: 50}), (a)-[:R]->(:M {k: 10})
            """
        When executing query:
            """
            MATCH (n:N) ORDER BY n.k DESC LIMIT 1 MATCH (n)-[:R]->(m) RETURN m.k AS k
            """
        Then the result should be, in order:
            | k  |
            | 50 |

    Scenario: ORDER BY and LIMIT at the start of a query
        Given an empty graph
        And parameters are:
            | x | 1 |
            | l | 1 |
        When executing query:
            """
            ORDER BY $x LIMIT $l RETURN 1 AS x
            """
        Then the result should be:
            | x |
            | 1 |

    Scenario: LIMIT before ORDER BY limits first and sorts after
        Given an empty graph
        And parameters are:
            | xs | [3, 1, 4, 2] |
            | l  | 2            |
        When executing query:
            """
            UNWIND $xs AS a LIMIT $l ORDER BY a RETURN a
            """
        Then the result should be, in order:
            | a |
            | 1 |
            | 3 |

    Scenario: LIMIT before SKIP limits first and skips after
        Given an empty graph
        And parameters are:
            | xs | [3, 1, 4, 2] |
            | l  | 2            |
            | s  | 1            |
        When executing query:
            """
            UNWIND $xs AS a LIMIT $l SKIP $s RETURN a
            """
        Then the result should be:
            | a |
            | 1 |

    Scenario: WITH WHERE then ORDER BY and LIMIT in a CALL subquery body
        Given an empty graph
        And parameters are:
            | xs | [2, 1] |
            | d  | 10     |
            | e  | 20     |
        When executing query:
            """
            UNWIND $xs AS a CALL (a) { UNWIND [a, a + $d, a + $e] AS z WITH z WHERE z < a + $e ORDER BY z DESC LIMIT 1 RETURN z } RETURN a, z ORDER BY a
            """
        Then the result should be, in order:
            | a | z  |
            | 1 | 11 |
            | 2 | 12 |

    Scenario: LIMIT ends a COUNT subquery body
        Given an empty graph
        And parameters are:
            | xs | [1, 2, 3] |
            | l  | 2         |
        When executing query:
            """
            RETURN COUNT { UNWIND $xs AS z LIMIT $l } AS c
            """
        Then the result should be:
            | c |
            | 2 |

    Scenario: ORDER BY and LIMIT in both UNION legs
        Given an empty graph
        And parameters are:
            | xs | [3, 1, 2] |
            | ys | [5, 4]    |
            | l  | 2         |
        When executing query:
            """
            UNWIND $xs AS a ORDER BY a LIMIT $l RETURN a UNION ALL UNWIND $ys AS a ORDER BY a DESC LIMIT 1 RETURN a
            """
        Then the result should be, in order:
            | a |
            | 1 |
            | 2 |
            | 5 |

    Scenario: ORDER BY before WHERE in a WITH projection
        Given an empty graph
        And parameters are:
            | xs | [3, 1, 2] |
            | lo | 1         |
            | l  | 2         |
        When executing query:
            """
            UNWIND $xs AS a WITH a ORDER BY a LIMIT $l WHERE a > $lo RETURN a
            """
        Then the result should be, in order:
            | a |
            | 2 |

    Scenario: SKIP and LIMIT stay usable as variable names and unaliased RETURN items
        Given an empty graph
        And parameters are:
            | xs | [3, 1, 2] |
            | l  | 2         |
        When executing query:
            """
            UNWIND $xs AS skip WITH skip, skip AS limit ORDER BY limit DESC LIMIT $l RETURN skip, limit
            """
        Then the result should be, in order:
            | skip | limit |
            | 3    | 3     |
            | 2    | 2     |
