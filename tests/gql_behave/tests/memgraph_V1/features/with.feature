Feature: With

    Scenario: With test 01:
        Given an empty graph
        And having executed:
            """
            CREATE (a:A), (b:B), (c:C), (d:D), (e:E), (a)-[:R]->(b), (b)-[:R]->(c), (b)-[:R]->(d), (c)-[:R]->(a), (c)-[:R]->(e), (d)-[:R]->(e)
            """
        When executing query:
            """
            MATCH (:A)--(a)-->() WITH a, COUNT(*) AS n WHERE n > 1 RETURN a
            """
        Then the result should be:
            | a    |
            | (:B) |

    Scenario: With test 02:
        Given an empty graph
        And having executed
            """
            CREATE (a:A{x: 1}), (b:B{x: 2}), (c:C{x: 3}), (d:D{x: 4}), (a)-[:R]->(b), (b)-[:R]->(c), (c)-[:R]->(d), (d)-[:R]->(a)
            """
        When executing query:
            """
            MATCH (a)--(b)
            WITH a, MAX(b.x) AS s
            RETURN a, s
            """
        Then the result should be:
            | a          |  s  |
            | (:A{x: 1}) |  4  |
            | (:B{x: 2}) |  3  |
            | (:C{x: 3}) |  4  |
            | (:D{x: 4}) |  3  |

    Scenario: With test 03:
        Given an empty graph
        And having executed
            """
            CREATE (a:A{x: 1}), (b:B{x: 2}), (a)-[:R]->(b), (a)-[:R]->(b), (b)-[:R]->(a), (b)-[:R]->(a)
            """
        When executing query:
            """
            MATCH (b)--(a)--(c)
            WITH a, (SUM(b.x)+SUM(c.x)) AS s
            RETURN a, s
            """
        Then the result should be:
            | a          | s  |
            | (:A{x: 1}) | 48 |
            | (:B{x: 2}) | 24 |

    Scenario: With test 04:
        Given an empty graph
        And having executed:
            """
            CREATE (a:A{x: 1}), (b:B{x: 2}), (c:C{x: 3}), (d:D{x: 4}), (e:E{x: 5}), (a)-[:R]->(b), (b)-[:R]->(c), (b)-[:R]->(d), (c)-[:R]->(a), (c)-[:R]->(e), (d)-[:R]->(e)
            """
        When executing query:
            """
            MATCH (c)--(a:B)--(b)--(d)
            WITH a, b, SUM(c.x)+SUM(d.x) AS n RETURN a, b, n
            """
        Then the result should be:
            | a          | b          | n   |
            | (:B{x: 2}) | (:A{x: 1}) | 13  |
            | (:B{x: 2}) | (:C{x: 3}) | 22  |
            | (:B{x: 2}) | (:D{x: 4}) | 14  |

    Scenario: With test 05:
        Given an empty graph
        And having executed:
            """
            CREATE (a:A{x: 1}), (b:B{x: 2}), (c:C{x: 3}), (d:D{x: 4}), (e:E{x: 5}), (a)-[:R]->(b), (b)-[:R]->(c), (b)-[:R]->(d), (c)-[:R]->(a), (c)-[:R]->(e), (d)-[:R]->(e)
            """
        When executing query:
            """
            MATCH (c)--(a:B)--(b)--(d)
            WITH a, b, AVG(c.x + d.x) AS n RETURN a, b, n
            """
        Then the result should be:
            | a          | b          | n   |
            | (:B{x: 2}) | (:A{x: 1}) | 6.5 |
            | (:B{x: 2}) | (:C{x: 3}) | 5.5 |
            | (:B{x: 2}) | (:D{x: 4}) | 7.0 |

    Scenario: With test 06:
        Given an empty graph
        And having executed:
            """
            CREATE (a:A{x: 1}), (b:B{x: 2}), (c:C{x: 3}), (d:D{x: 4}), (e:E{x: 5}), (a)-[:R]->(b), (b)-[:R]->(c), (b)-[:R]->(d), (c)-[:R]->(a), (c)-[:R]->(e), (d)-[:R]->(e)
            """
        When executing query:
            """
            MATCH (c)--(a:B)--(b)--(d)
            WITH a, b, AVG(c.x + d.x) AS n RETURN MAX(n) AS n
            """
        Then the result should be:
            | n   |
            | 7.0 |

    Scenario: With test 07:
        Given an empty graph
        And having executed:
            """
            CREATE (a:A{x: 1}), (b:B{x: 2}), (c:C{x: 3}), (d:D{x: 4}), (e:E{x: 5}), (a)-[:R]->(b), (b)-[:R]->(c), (b)-[:R]->(d), (c)-[:R]->(a), (c)-[:R]->(e), (d)-[:R]->(e)
            """
        When executing query:
            """
            MATCH (c)--(a:B)--(b)--(d)
            WITH a, b, AVG(c.x + d.x) AS n
            WITH a, MAX(n) AS n RETURN a, n
            """
        Then the result should be:
            | a          | n   |
            | (:B{x: 2}) | 7.0 |

    Scenario: With test 08:
        Given an empty graph
        When executing query:
            """
            CREATE (a), (b) WITH a, b CREATE (a)-[r:R]->(b) RETURN r
            """
        Then the result should be:
            | r    |
            | [:R] |

    Scenario: With test 09:
        Given an empty graph
        When executing query:
            """
            CREATE (a), (b) WITH a, b SET a:X SET b:Y WITH a, b MATCH(x:X) RETURN x
            """
        Then the result should be:
            | x    |
            | (:X) |

    Scenario: With test 10:
        Given an empty graph
        When executing query:
            """
            CREATE (a), (b), (a)-[:R]->(b) WITH a, b SET a:X SET b:Y
            WITH a MATCH(x:X)--(b) RETURN x, x AS y
            """
        Then the result should be:
            | x    | y    |
            | (:X) | (:X) |

    Scenario: With test 10:
        Given an empty graph
        And having executed:
            """
            CREATE (a:A{x: 1}), (b:B{x: 2}), (c:C{x: 3}), (d:D{x: 4}), (e:E{x: 5}), (a)-[:R]->(b), (b)-[:R]->(c), (b)-[:R]->(d), (c)-[:R]->(a), (c)-[:R]->(e), (d)-[:R]->(e)
            """
        When executing query:
            """
            MATCH (c)--(a:B)--(b)--(d) WITH a, b, AVG(c.x + d.x) AS av WITH AVG(av) AS avg
            MATCH (c)--(a:B)--(b)--(d) WITH a, b, avg, AVG(c.x + d.x) AS av WHERE av>avg RETURN av
            """
        Then the result should be:
            | av  |
            | 6.5 |
            | 7.0 |

    Scenario: With test 11:
        Given an empty graph
        And having executed:
            """
            CREATE(:A{a: 1}), (:B{a: 1}), (:C{a: 1}), (:D{a: 4}), (:E{a: 5})
            """
        When executing query:
            """
            MATCH(n) WITH n.a AS a
            ORDER BY a LIMIT 4
            RETURN a
            """
        Then the result should be, in order:
            | a |
            | 1 |
            | 1 |
            | 1 |
            | 4 |

    Scenario: With test 12:
        Given an empty graph
        And having executed:
            """
            CREATE(:A{a: 1}), (:B{a: 5}), (:C{a: 2}), (:D{a: 3}), (:E{a: 5})
            """
        When executing query:
            """
            MATCH(n) WITH n.a AS a
            ORDER BY a SKIP 2
            RETURN a
            """
        Then the result should be, in order:
            | a |
            | 3 |
            | 5 |
            | 5 |

    Scenario: With test 13:
        Given an empty graph
        And having executed:
            """
            CREATE(:A{a: 1}), (:B{a: 5}), (:C{a: 2}), (:D{a: 3}), (:E{a: 5})
            """
        When executing query:
            """
            MATCH(n) WITH n.a AS a
            ORDER BY a
            RETURN a
            """
        Then the result should be, in order:
            | a |
            | 1 |
            | 2 |
            | 3 |
            | 5 |
            | 5 |

    Scenario: With test 14:
        Given an empty graph
        And having executed:
            """
            CREATE(:A{a: 1}), (:B{a: 5}), (:C{a: 1}), (:D{a: 3}), (:E{a: 5})
            """
        When executing query:
            """
            MATCH(n) WITH DISTINCT n.a AS a
            RETURN a
            """
        Then the result should be:
            | a |
            | 1 |
            | 3 |
            | 5 |

    Scenario: With test 15:
        Given an empty graph
        And having executed:
            """
            CREATE ({id: 0})
            """
        When executing query:
            """
            MATCH (n) WITH n RETURN *
            """
        Then the result should be:
            | n         |
            | ({id: 0}) |

    Scenario: With test 16:
        Given an empty graph
        And having executed:
            """
            CREATE ({id: 0}) CREATE ({id:1});
            """
        When executing query:
            """
            MATCH (n) RETURN n.id AS id;
            """
        Then the result should be:
            | id |
            | 0  |
            | 1  |

    Scenario: With test 17:
        Given an empty graph
        And having executed:
            """
            CREATE ({name: "node1"})
            """
        When executing query:
            """
            MATCH (n) WITH n AS node
            CREATE (m:node.name)
            """
        When executing query:
            """
            MATCH (n:node1) RETURN n;
            """
        Then the result should be:
            | n        |
            | (:node1) |

    Scenario: With test 18:
        Given an empty graph
        And having executed:
            """
            CREATE ({name: "LabelToAdd"})
            """
        When executing query:
            """
            MATCH (n) WITH n AS node
            SET node:node.name
            """
        When executing query:
            """
            MATCH (n) RETURN n;
            """
        Then the result should be:
            | n                                  |
            | (:LabelToAdd {name: 'LabelToAdd'}) |

    Scenario: With test 19:
        Given an empty graph
        And having executed:
            """
            CREATE (:labelToRemove {name: 'labelToRemove'})
            """
        When executing query:
            """
            MATCH (n) WITH n AS node
            REMOVE node:node.name
            """
        When executing query:
            """
            MATCH (n) RETURN n;
            """
        Then the result should be:
            | n                         |
            | ({name: 'labelToRemove'}) |

    Scenario: With test 20:
        Given an empty graph
        And having executed:
            """
            CREATE ({name: 'label1'})
            """
        When executing query:
            """
            MATCH (n) WITH n AS node
            SET node:node.name:label2
            """
        When executing query:
            """
            MATCH (n) RETURN n;
            """
        Then the result should be:
            | n                                 |
            | (:label1:label2 {name: 'label1'}) |

    Scenario: With test 21:
        Given an empty graph
        And having executed:
            """
            CREATE ({name: 'label1'})
            """
        When executing query:
            """
            MATCH (n) WITH n AS node
            SET node:label2:node.name
            """
        When executing query:
            """
            MATCH (n) RETURN n;
            """
        Then the result should be:
            | n                                 |
            | (:label2:label1 {name: 'label1'}) |

    Scenario: With test 22:
        Given an empty graph
        And having executed:
            """
            WITH {value: {label: "labelvalue"}} as label
            CREATE (n:label.value.label);
            """
        When executing query:
            """
            MATCH (n) RETURN n;
            """
        Then the result should be:
            | n             |
            | (:labelvalue) |

    Scenario: With test 23:
        Given an empty graph
        And having executed:
            """
            CREATE ({name: "node1"})
            """
        When executing query:
            """
            MATCH (n) WITH n AS node
            CREATE ()-[:node.name]->()
            """
        When executing query:
            """
            MATCH ()-[r]->() RETURN r;
            """
        Then the result should be:
            | r        |
            | [:node1] |

    Scenario: With test 24 (dynamic not ):
        Given an empty graph
        And having executed:
            """
            CREATE ({name: "node1"})
            """
        When executing query:
            """
            MATCH (n) WITH n AS node
            CREATE ()-[:node.name]->()
            """
        When executing query:
            """
            MATCH ()-[r]->() RETURN r;
            """
        Then the result should be:
            | r        |
            | [:node1] |

    Scenario: With test 25 (dynamic node labels not being able to pass match):
        Given an empty graph
        When executing query:
            """
            WITH {value: {labelz: "labelz"}} as labelz
            MATCH (n:labelz.value.labelz) RETURN n;
            """
        Then an error should be raised

    Scenario: With test 26 (dynamic node labels not being able to pass merge):
        Given an empty graph
        When executing query:
            """
            WITH {value: {labelz: "labelz"}} as labelz
            MERGE (n:labelz.value.labelz);
            """
        Then an error should be raised

    Scenario: With test 27 (dynamic edge type not able to pass match):
        Given an empty graph
        When executing query:
            """
            WITH {value: {edge_type: "edgetypevalue"}} as edge_type
            MATCH ()-[r:edge_type.value.edge_type]->();
            """
        Then an error should be raised

    Scenario: With test 28 (dynamic edge type not able to pass merge):
        Given an empty graph
        When executing query:
            """
            WITH {value: {edge_type: "edgetypevalue"}} as edge_type
            MERGE ()-[r:edge_type.value.edge_type]->();
            """
        Then an error should be raised

    Scenario: With test 29 (WHERE after ORDER BY reads a symbol the projection did not output):
        Given an empty graph
        And having executed:
            """
            CREATE (:Person {name: 'Zoe', age: 10})
            CREATE (:Person {name: 'Regina', age: 20})
            CREATE (:Person {name: 'Bob', age: 30})
            """
        When executing query:
            """
            MATCH (p:Person)
            WITH p.name AS n
            ORDER BY n
            WHERE p.age > 25
            RETURN n
            """
        Then the result should be:
            | n     |
            | 'Bob' |

    Scenario: A projected property keeps its value past a later SET
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 4) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n, n.x AS c
            MATCH (z:N) SET z.x = 100
            RETURN DISTINCT n.i AS i, c
            """
        Then the result should be:
            | i | c |
            | 1 | 1 |
            | 2 | 2 |
            | 3 | 3 |
            | 4 | 4 |

    Scenario: A projection deferred past ORDER BY LIMIT reads no later write
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 8) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n AS m, n.x AS c ORDER BY n.i LIMIT 4
            MATCH (z:N) SET z.x = 100
            RETURN DISTINCT m.i AS i, c ORDER BY i
            """
        Then the result should be:
            | i | c |
            | 1 | 1 |
            | 2 | 2 |
            | 3 | 3 |
            | 4 | 4 |

    Scenario: A CALL body's RETURN keeps its value past a later SET
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 4) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            CALL { MATCH (n:N) RETURN n.i AS i, n.x AS c }
            MATCH (z:N) SET z.x = 100
            RETURN DISTINCT i, c
            """
        Then the result should be:
            | i | c |
            | 1 | 1 |
            | 2 | 2 |
            | 3 | 3 |
            | 4 | 4 |

    Scenario: A projection keeps its value past a writing CALL
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 4) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n, n.x AS c
            CALL { MATCH (z:N) SET z.x = 100 }
            RETURN n.i AS i, c
            """
        Then the result should be:
            | i | c |
            | 1 | 1 |
            | 2 | 2 |
            | 3 | 3 |
            | 4 | 4 |

    Scenario: An aggregate that a CALL body returns keeps its value past a later SET
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 3) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) CALL { MATCH (m:N) RETURN sum(m.x) AS s }
            SET n.x = 100
            RETURN s
            """
        Then the result should be:
            | s |
            | 6 |
            | 6 |
            | 6 |

    Scenario: A WHEN predicate of a CALL body reads the graph before a later SET
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 3) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n, n.i AS i
            CALL (n) { WHEN n.x < 10 THEN RETURN 'before' AS c ELSE RETURN 'after' AS c }
            MATCH (z:N) SET z.x = 100
            RETURN DISTINCT i, c
            """
        Then the result should be:
            | i | c        |
            | 1 | 'before' |
            | 2 | 'before' |
            | 3 | 'before' |

    Scenario: A constant column of an OPTIONAL CALL keeps its value past a later writing CALL
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 3) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) OPTIONAL CALL (n) { WITH n WHERE n.x < 10 RETURN 1 AS o }
            WITH n, coalesce(o, 0) AS c
            CALL { MATCH (z:N) SET z.x = 100 WITH count(z) AS k RETURN k }
            RETURN n.i AS i, c
            """
        Then the result should be:
            | i | c |
            | 1 | 1 |
            | 2 | 1 |
            | 3 | 1 |

    Scenario: A projection keeps its value past a writing CALL whose body has a WITH
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 3) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n, n.x AS c
            CALL { MATCH (z:N) SET z.x = 100 WITH count(z) AS k RETURN k }
            RETURN n.i AS i, c
            """
        Then the result should be:
            | i | c |
            | 1 | 1 |
            | 2 | 2 |
            | 3 | 3 |

    Scenario: A projection reads the write of an earlier UNION part
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 3) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (a:N) SET a.x = 100 RETURN 0 AS c
            UNION ALL
            MATCH (n:N) WITH n, n.x AS c SET n.y = 1 RETURN c
            """
        Then the result should be:
            | c |
            | 0 |
            | 0 |
            | 0 |
            | 100 |
            | 100 |
            | 100 |

    Scenario: Several projected properties of a node keep their values past a later SET
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 3) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n.x AS c, n.i AS d, n.x + n.i AS e
            MATCH (z:N) SET z.x = 100, z.i = 50
            RETURN DISTINCT c, d, e
            """
        Then the result should be:
            | c | d | e |
            | 1 | 1 | 2 |
            | 2 | 2 | 4 |
            | 3 | 3 | 6 |

    Scenario: A projected label list keeps its value past a later SET of a label
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 4) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n, labels(n) AS l
            MATCH (z:N) SET z:Y
            RETURN DISTINCT n.i AS i, l
            """
        Then the result should be:
            | i | l |
            | 1 | ['N'] |
            | 2 | ['N'] |
            | 3 | ['N'] |
            | 4 | ['N'] |

    Scenario: A projected degree keeps its value past a later CREATE of an edge
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 4) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n, degree(n) AS d
            MATCH (z:N) CREATE (z)-[:R]->(:M)
            RETURN DISTINCT n.i AS i, d
            """
        Then the result should be:
            | i | d |
            | 1 | 0 |
            | 2 | 0 |
            | 3 | 0 |
            | 4 | 0 |

    Scenario: A projected property map keeps its value past a later SET
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 4) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n, properties(n) AS p
            MATCH (z:N) SET z.x = 100
            RETURN DISTINCT n.i AS i, p.x AS c
            """
        Then the result should be:
            | i | c |
            | 1 | 1 |
            | 2 | 2 |
            | 3 | 3 |
            | 4 | 4 |

    Scenario: A projected dynamic property keeps its value past a later SET
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 4) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            MATCH (n:N) WITH n, n['x'] AS c
            MATCH (z:N) SET z.x = 100
            RETURN DISTINCT n.i AS i, c
            """
        Then the result should be:
            | i | c |
            | 1 | 1 |
            | 2 | 2 |
            | 3 | 3 |
            | 4 | 4 |

    Scenario: A projection under periodic commit reads a later write
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 4) AS i CREATE (:N {i: i, x: i})
            """
        When executing query:
            """
            USING PERIODIC COMMIT 1
            MATCH (n:N) WITH n, n.x AS c
            MATCH (z:N) SET z.x = 100
            RETURN DISTINCT c
            """
        Then the result should be:
            | c   |
            | 1   |
            | 100 |

    Scenario: A node that MERGE binds is still bound past a CALL body and a later write
        Given an empty graph
        And having executed:
            """
            UNWIND range(1, 3) AS i CREATE (:T {i: i})
            """
        And having executed:
            """
            CREATE (:Hub {name: 'h'})
            """
        And having executed:
            """
            UNWIND [1, 2] AS i
            MERGE (t:T {i: i})
            CALL { MATCH (h:Hub) RETURN h.name AS name }
            DETACH DELETE t
            """
        When executing query:
            """
            MATCH (n) RETURN labels(n) AS labels, n.i AS i
            """
        Then the result should be:
            | labels  | i    |
            | ['T']   | 3    |
            | ['Hub'] | null |

    Scenario: The total weight of a weighted path keeps its value past a CALL body and a later write
        Given an empty graph
        And having executed:
            """
            CREATE (:N {i: 1})-[:E {w: 1}]->(:N {i: 2})-[:E {w: 2}]->(:N {i: 3}), (:Z {x: 1})
            """
        And having executed:
            """
            MATCH (:N {i: 1})-[*WSHORTEST (r, n | r.w) total]->(b:N)
            CALL { MATCH (z:Z) RETURN z.x + 0 AS x }
            CREATE (:L {i: b.i, total: total})
            """
        When executing query:
            """
            MATCH (l:L) RETURN l.i AS i, l.total AS total
            """
        Then the result should be:
            | i | total |
            | 2 | 1     |
            | 3 | 3     |

    Scenario: The total weight of a weighted path keeps its value in a join with another pattern
        Given an empty graph
        And having executed:
            """
            CREATE (:N {i: 1})-[:E {w: 1}]->(:N {i: 2})-[:E {w: 2}]->(:N {i: 3})
            """
        And having executed:
            """
            UNWIND range(1, 300) AS i CREATE (:Z {i: i})
            """
        When executing query:
            """
            MATCH (:N {i: 1})-[*WSHORTEST (r, n | r.w) total]->(b:N), (z:Z) WHERE z.i = b.i
            RETURN b.i AS i, total
            """
        Then the result should be:
            | i | total |
            | 2 | 1     |
            | 3 | 3     |
