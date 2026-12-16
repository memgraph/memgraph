# Copyright 2026 Memgraph Ltd.
#
# Use of this software is governed by the Business Source License
# included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
# License, and you may not use this file except in compliance with the Business Source License.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0, included in the file
# licenses/APL.txt.

Feature: Write visibility
  Cypher conformance for the state a clause reads when the same query also writes. A clause reads
  the graph as the clauses before it left it: every write they made, for every row, and none of the
  writes a later clause makes, not even for a row that came before. Each clause consumes all of its
  input before the next one starts, which is what makes that state exist.

  Which of those a read was given used to depend on the shape it was written in, so the scenarios
  below spell one read many ways and expect one answer. The expected values were taken from the
  specification where it states them and from Neo4j otherwise.

  # The specification's own worked example, with the numbers it gives: two pre-existing nodes,
  # eight rows out and ten created, twelve in the graph.
  Scenario: Each clause consumes every row before the next one starts
    Given an empty graph
    And having executed
      """
      CREATE (), ()
      """
    When executing query:
      """
      MATCH () CREATE () WITH * MATCH () CREATE () RETURN count(*) AS rows
      """
    Then the result should be:
      | rows |
      | 8    |

  Scenario: The graph after that example holds every node it created
    Given an empty graph
    And having executed
      """
      CREATE (), ()
      """
    And having executed
      """
      MATCH () CREATE () WITH * MATCH () CREATE ()
      """
    When executing query:
      """
      MATCH (n) RETURN count(n) AS total
      """
    Then the result should be:
      | total |
      | 12    |

  # One read, spelled every way the language allows, against a record the clause before it created.
  Scenario: A subquery reads a created record through a named property
    Given an empty graph
    When executing query:
      """
      CREATE ({a: 1}) RETURN EXISTS { MATCH (m) WHERE m.a > 0 AND m.a < 5 } AS e
      """
    Then the result should be:
      | e    |
      | true |

  Scenario: A subquery reads a created record through a name-keyed property
    Given an empty graph
    When executing query:
      """
      CREATE ({a: 1}) RETURN EXISTS { MATCH (m) WHERE m["a"] > 0 } AS e
      """
    Then the result should be:
      | e    |
      | true |

  Scenario: A subquery reads a created record through a label test
    Given an empty graph
    When executing query:
      """
      CREATE (:L {a: 1}) RETURN EXISTS { MATCH (m) WHERE m:L } AS e
      """
    Then the result should be:
      | e    |
      | true |

  Scenario: A subquery reads a created record through the properties function
    Given an empty graph
    When executing query:
      """
      CREATE ({a: 1}) RETURN EXISTS { MATCH (m) WHERE properties(m).a > 0 } AS e
      """
    Then the result should be:
      | e    |
      | true |

  Scenario: A subquery reads a created record through the keys function
    Given an empty graph
    When executing query:
      """
      CREATE ({a: 1}) RETURN EXISTS { MATCH (m) WHERE size(keys(m)) > 0 } AS e
      """
    Then the result should be:
      | e    |
      | true |

  Scenario: A subquery reads a created record through the labels function
    Given an empty graph
    When executing query:
      """
      CREATE (:L {a: 1}) RETURN EXISTS { MATCH (m) WHERE size(labels(m)) > 0 } AS e
      """
    Then the result should be:
      | e    |
      | true |

  Scenario: A subquery reads a created path through a fixed-length expansion
    Given an empty graph
    When executing query:
      """
      CREATE (:L)-[:E]->(:L) RETURN EXISTS { MATCH (x:L)-[:E]->(y:L) } AS e
      """
    Then the result should be:
      | e    |
      | true |

  # A variable-length expansion reads only at the older view, so it answers this only once the
  # command has moved on from the write.
  Scenario: A subquery reads a created path through a variable-length expansion
    Given an empty graph
    When executing query:
      """
      CREATE (:L)-[:E]->(:L) RETURN EXISTS { MATCH (x:L)-[*1..2]->(y:L) } AS e
      """
    Then the result should be:
      | e    |
      | true |

  Scenario: A count subquery reads a created path through a variable-length expansion
    Given an empty graph
    When executing query:
      """
      CREATE (:L)-[:E]->(:L) RETURN COUNT { MATCH (x:L)-[*1..2]->(y:L) } AS c
      """
    Then the result should be:
      | c |
      | 1 |

  Scenario: A pattern-form exists reads a created path from a bound node
    Given an empty graph
    When executing query:
      """
      CREATE (a:L)-[:E]->(:L) RETURN EXISTS((a)-[*1..2]->(:L)) AS e
      """
    Then the result should be:
      | e    |
      | true |

  Scenario: A comprehension reads a created path from a node the same clause bound
    Given an empty graph
    When executing query:
      """
      CREATE (a:L)-[:E]->(:L) RETURN size([(a)-[*1..2]->(m:L) | 1]) AS c
      """
    Then the result should be:
      | c |
      | 1 |

  Scenario: A comprehension before a write reads what the write before it created
    Given an empty graph
    When executing query:
      """
      CREATE (a:L)-[:E]->(:L) SET a.n = size([(a)-[*1..2]->(m:L) | 1]) RETURN a.n AS n
      """
    Then the result should be:
      | n |
      | 1 |

  Scenario: A subquery reads a created record through an index
    Given an empty graph
    And having executed
      """
      CREATE INDEX ON :L(a)
      """
    When executing query:
      """
      CREATE (:L {a: 1}) RETURN EXISTS { MATCH (m:L) WHERE m.a = 1 } AS e
      """
    Then the result should be:
      | e    |
      | true |

  Scenario: A subquery reads a property an earlier clause set
    Given an empty graph
    And having executed
      """
      CREATE (:P {name: 'A'})-[:R]->(:P {name: 'B'})
      """
    When executing query:
      """
      MATCH (a:P {name: 'A'}) SET a.flag = 1 RETURN EXISTS { MATCH (b:P) WHERE b.flag = 1 } AS r
      """
    Then the result should be:
      | r    |
      | true |

  Scenario: A subquery reads a label an earlier clause set
    Given an empty graph
    And having executed
      """
      CREATE (:P {name: 'A'})-[:R]->(:P {name: 'B'})
      """
    When executing query:
      """
      MATCH (a:P {name: 'A'}) SET a:L RETURN EXISTS { MATCH (x:L) } AS r
      """
    Then the result should be:
      | r    |
      | true |

  Scenario: A comprehension reads a property an earlier clause set
    Given an empty graph
    And having executed
      """
      CREATE (:P {name: 'A'})-[:R]->(:P {name: 'B'})
      """
    When executing query:
      """
      MATCH (a:P {name: 'A'}) SET a.flag = 1 RETURN size([(b:P)-[:R]->() WHERE b.flag = 1 | b]) AS r
      """
    Then the result should be:
      | r |
      | 1 |

  # The other direction: a write in a later clause cannot change what an earlier clause already
  # read, not even for a row that reaches that clause after the write has run for an earlier row.
  # Both symbols range over both records, so the second row's projection reads a record the first
  # row's write has already changed.
  Scenario: A later property write does not reach an earlier projection
    Given an empty graph
    And having executed
      """
      CREATE ({p: 1}), ({p: 2})
      """
    When executing query:
      """
      MATCH (a),(b) WITH a, b.p AS seen SET a.p = 99 RETURN seen ORDER BY seen
      """
    Then the result should be, in order:
      | seen |
      | 1    |
      | 1    |
      | 2    |
      | 2    |

  Scenario: A later property removal does not reach an earlier projection
    Given an empty graph
    And having executed
      """
      CREATE ({p: 1}), ({p: 2})
      """
    When executing query:
      """
      MATCH (a),(b) WITH a, b.p AS seen REMOVE a.p RETURN seen ORDER BY seen
      """
    Then the result should be, in order:
      | seen |
      | 1    |
      | 1    |
      | 2    |
      | 2    |

  Scenario: A later write in a subquery does not reach an earlier projection
    Given an empty graph
    And having executed
      """
      CREATE ({p: 1}), ({p: 2})
      """
    When executing query:
      """
      MATCH (a),(b) WITH a, b.p AS seen CALL (a) { SET a.p = 99 } RETURN seen ORDER BY seen
      """
    Then the result should be, in order:
      | seen |
      | 1    |
      | 1    |
      | 2    |
      | 2    |

  Scenario: A later write in a foreach does not reach an earlier projection
    Given an empty graph
    And having executed
      """
      CREATE ({p: 1}), ({p: 2})
      """
    When executing query:
      """
      MATCH (a),(b) WITH a, b.p AS seen FOREACH (x IN [1] | SET a.p = 99) RETURN seen ORDER BY seen
      """
    Then the result should be, in order:
      | seen |
      | 1    |
      | 1    |
      | 2    |
      | 2    |

  # The branches of a union are ordered the same way clauses are: a later branch reads what an
  # earlier one wrote, and an earlier one reads nothing of a later.
  Scenario: A later union branch reads what an earlier branch wrote
    Given an empty graph
    When executing query:
      """
      CREATE (:U1) RETURN 1 AS c UNION ALL MATCH (u:U1) RETURN 2 AS c
      """
    Then the result should be, in order:
      | c |
      | 1 |
      | 2 |

  Scenario: A later union branch reads a node an earlier branch created
    Given an empty graph
    And having executed
      """
      CREATE (:Person {name: 'Alice'})
      """
    When executing query:
      """
      MATCH (a:Person {name: 'Alice'}) CREATE (:Person {name: 'Bob'}) RETURN a.name AS name
      UNION
      MATCH (p:Person) RETURN p.name AS name
      """
    Then the result should be:
      | name    |
      | 'Alice' |
      | 'Bob'   |

  Scenario: A later union branch reads a relationship an earlier branch created
    Given an empty graph
    When executing query:
      """
      CREATE (:A)-[:R]->(:B) RETURN 1 AS c UNION ALL MATCH ()-[r:R]->() RETURN 2 AS c
      """
    Then the result should be, in order:
      | c |
      | 1 |
      | 2 |

  Scenario: A later union branch counts what an earlier branch created
    Given an empty graph
    When executing query:
      """
      CREATE (:Q) RETURN 1 AS c UNION ALL MATCH (q:Q) RETURN count(q) AS c
      """
    Then the result should be, in order:
      | c |
      | 1 |
      | 1 |

  Scenario: An earlier union branch does not read what a later branch wrote
    Given an empty graph
    When executing query:
      """
      MATCH (b:B) RETURN 1 AS c UNION ALL CREATE (:B) RETURN 2 AS c
      """
    Then the result should be:
      | c |
      | 2 |

  Scenario: Three union branches each read what the branch before them wrote
    Given an empty graph
    When executing query:
      """
      CREATE (:A) RETURN 1 AS c
      UNION ALL MATCH (a:A) CREATE (:B) RETURN 2 AS c
      UNION ALL MATCH (b:B) RETURN 3 AS c
      """
    Then the result should be, in order:
      | c |
      | 1 |
      | 2 |
      | 3 |

  Scenario: Two writing union branches each read the graph their predecessor left
    Given an empty graph
    When executing query:
      """
      CREATE (:A) WITH 1 AS x MATCH (a:A) RETURN count(a) AS c
      UNION ALL
      CREATE (:A) WITH 1 AS x MATCH (a:A) RETURN count(a) AS c
      """
    Then the result should be, in order:
      | c |
      | 1 |
      | 2 |

  Scenario: An optional match in a later union branch finds what a merge in an earlier one made
    Given an empty graph
    And having executed
      """
      CREATE (:Person {name: 'Alice'}), (:Person {name: 'Bob'})
      """
    When executing query:
      """
      MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}) MERGE (a)-[:KNOWS]->(b) RETURN a.name AS n
      UNION ALL
      MATCH (x:Person {name: 'Alice'}) OPTIONAL MATCH (x)-[:KNOWS]->(y) RETURN y.name AS n
      """
    Then the result should be, in order:
      | n       |
      | 'Alice' |
      | 'Bob'   |

  # A subquery body runs once per input row and is a clause of its own, so a later row reads what
  # an earlier row's body wrote.
  Scenario: A later row of a subquery reads what an earlier row of it wrote
    Given an empty graph
    When executing query:
      """
      UNWIND [1, 2] AS x
      CALL (x) { MATCH (f:F) WITH count(f) AS seen CREATE (:F {seen: seen}) RETURN seen AS s }
      RETURN s ORDER BY s
      """
    Then the result should be, in order:
      | s |
      | 0 |
      | 1 |

  Scenario: A subquery reads what the clause before it wrote
    Given an empty graph
    When executing query:
      """
      CREATE (:D) WITH 1 AS x CALL (x) { MATCH (d:D) RETURN count(d) AS c } RETURN c
      """
    Then the result should be:
      | c |
      | 1 |

  Scenario: A clause after a subquery reads what the subquery wrote
    Given an empty graph
    When executing query:
      """
      CALL () { CREATE (:S) RETURN 1 AS d } WITH d RETURN COUNT { MATCH (s:S) } AS seen
      """
    Then the result should be:
      | seen |
      | 1    |

  # Deletion is read the same way a write is.
  Scenario: A later clause reads a deletion the clause before it made
    Given an empty graph
    And having executed
      """
      CREATE (:L), (:L)
      """
    When executing query:
      """
      MATCH (n:L) WITH n LIMIT 1 DELETE n RETURN COUNT { MATCH (m:L) } AS remaining
      """
    Then the result should be:
      | remaining |
      | 1         |

  Scenario: A later clause reads a relationship deletion the clause before it made
    Given an empty graph
    And having executed
      """
      CREATE (:D1)-[:R]->(:D2)
      """
    When executing query:
      """
      MATCH ()-[r:R]->() DELETE r RETURN COUNT { MATCH ()-[q:R]->() } AS edges
      """
    Then the result should be:
      | edges |
      | 0     |

  Scenario: An earlier projection keeps the value of a record a later clause deletes
    Given an empty graph
    And having executed
      """
      CREATE ({p: 1}), ({p: 2})
      """
    When executing query:
      """
      MATCH (a),(b) WITH a, b.p AS seen DELETE a RETURN seen ORDER BY seen
      """
    Then the result should be, in order:
      | seen |
      | 1    |
      | 1    |
      | 2    |
      | 2    |

  Scenario: A merge reads what an earlier clause created
    Given an empty graph
    When executing query:
      """
      CREATE (:M {k: 1}) WITH 1 AS x MERGE (a:M {k: 1}) RETURN COUNT { MATCH (m:M) } AS total
      """
    Then the result should be:
      | total |
      | 1     |

  Scenario: A second merge of one key reads what the first merge made
    Given an empty graph
    When executing query:
      """
      MERGE (a:M {k: 1}) WITH a MERGE (b:M {k: 1}) RETURN COUNT { MATCH (m:M) } AS total
      """
    Then the result should be:
      | total |
      | 1     |

  Scenario: A later clause reads a label an earlier clause set
    Given an empty graph
    When executing query:
      """
      CREATE (a) WITH a SET a:Q RETURN COUNT { MATCH (m:Q) } AS seen
      """
    Then the result should be:
      | seen |
      | 1    |

  Scenario: A later clause reads a label an earlier clause removed
    Given an empty graph
    And having executed
      """
      CREATE (:Q), (:Q)
      """
    When executing query:
      """
      MATCH (n:Q) WITH n LIMIT 1 REMOVE n:Q RETURN COUNT { MATCH (m:Q) } AS seen
      """
    Then the result should be:
      | seen |
      | 1    |

  Scenario: An order by after a write sorts on the written value
    Given an empty graph
    And having executed
      """
      CREATE (:S {v: 3}), (:S {v: 1}), (:S {v: 2})
      """
    When executing query:
      """
      MATCH (s:S) SET s.v = s.v * 10 WITH s ORDER BY s.v RETURN collect(s.v) AS vs
      """
    Then the result should be:
      | vs           |
      | [10, 20, 30] |

  Scenario: An aggregate in a later clause reads what a cross-row write left
    Given an empty graph
    And having executed
      """
      CREATE (:AG {v: 1}), (:AG {v: 2}), (:AG {v: 3})
      """
    When executing query:
      """
      MATCH (a:AG) SET a.v = 1 WITH a RETURN sum(a.v) AS total
      """
    Then the result should be:
      | total |
      | 3     |

  Scenario: Alternating reads and writes each read the state left to them
    Given an empty graph
    And having executed
      """
      CREATE (:L)
      """
    When executing query:
      """
      MATCH (a:L) CREATE (:L) WITH * MATCH (b:L) CREATE (:L) WITH * MATCH (c:L) RETURN count(c) AS c
      """
    Then the result should be:
      | c |
      | 8 |

  # Committing in batches bounds how much uncommitted writing one transaction holds. It does not
  # change which state a later clause reads. Refused in on-disk storage, so this suite only.
  Scenario: A branch reads every row's write under a periodic commit
    Given an empty graph
    When executing query:
      """
      USING PERIODIC COMMIT 1 UNWIND [1, 2] AS i CREATE (:L {v: i}) RETURN COUNT { MATCH (n:L) } AS c ORDER BY c
      """
    Then the result should be, in order:
      | c |
      | 2 |
      | 2 |

  Scenario: A branch held at the older view reads every row's write under a periodic commit
    Given an empty graph
    When executing query:
      """
      USING PERIODIC COMMIT 1 UNWIND [1, 2] AS i CREATE (:L)-[:E]->(:L)
      RETURN size([(a:L)-[*1..2]->(b:L) | 1]) AS c ORDER BY c
      """
    Then the result should be, in order:
      | c |
      | 2 |
      | 2 |

  Scenario: A projection's read survives a write clause standing behind a MERGE
    Given an empty graph
    And having executed:
      """
      CREATE (:S {p: 0}), (:A), (:A), (:A)
      """
    When executing query:
      """
      MATCH (n:A) MATCH (s:S)
      WITH n, s, s.p AS p
      MERGE (:B)
      SET s.p = 1
      RETURN p
      """
    Then the result should be:
      | p |
      | 0 |
      | 0 |
      | 0 |

  Scenario: A write clause's own read does not see a later clause's write
    Given an empty graph
    And having executed:
      """
      CREATE (:P {b: 1}), (:P {b: 2})
      """
    When executing query:
      """
      MATCH (p:P) MATCH (q:P)
      CREATE (:Rec {v: q.b})
      SET q.b = 99
      WITH count(*) AS ignored
      MATCH (r:Rec) WHERE r.v = 99
      RETURN count(r) AS leaked
      """
    Then the result should be:
      | leaked |
      | 0      |

  Scenario: An assignment's read does not see a later clause's write
    Given an empty graph
    And having executed:
      """
      CREATE (:P {b: 1}), (:P {b: 2})
      """
    When executing query:
      """
      MATCH (p:P) MATCH (q:P)
      SET p.seen = q.b
      SET q.b = 99
      WITH count(*) AS ignored
      MATCH (n:P) WHERE n.seen = 99
      RETURN count(n) AS leaked
      """
    Then the result should be:
      | leaked |
      | 0      |

  # The label a SET applies can be named by an expression, which reads a record as a value does.
  Scenario: A label named by an expression does not see a later clause's write
    Given an empty graph
    And having executed:
      """
      CREATE (:P {kind: 'One'}), (:P {kind: 'Two'})
      """
    When executing query:
      """
      MATCH (p:P) MATCH (q:P)
      SET p:$(q.kind)
      SET q.kind = 'Zzz'
      WITH count(*) AS ignored
      MATCH (n:Zzz)
      RETURN count(n) AS leaked
      """
    Then the result should be:
      | leaked |
      | 0      |

  Scenario: A subquery sees a write the clauses before it made
    Given an empty graph
    When executing query:
      """
      CREATE (:X)
      CALL { MATCH (x:X) RETURN count(x) AS c }
      RETURN c
      """
    Then the result should be:
      | c |
      | 1 |

  Scenario: A scoped subquery sees a write the clauses before it made
    Given an empty graph
    When executing query:
      """
      CREATE (:X)
      CALL () { MATCH (x:X) RETURN count(x) AS c }
      RETURN c
      """
    Then the result should be:
      | c |
      | 1 |

  Scenario: Wrapping a read in a subquery does not change what it sees
    Given an empty graph
    When executing query:
      """
      UNWIND [1, 2] AS x
      CREATE ()
      CALL { OPTIONAL MATCH (v) RETURN count(v) AS seen }
      RETURN x, seen ORDER BY x
      """
    Then the result should be, in order:
      | x | seen |
      | 1 | 2    |
      | 2 | 2    |

  Scenario: A MERGE pattern's read does not see a later clause's write
    Given an empty graph
    And having executed:
      """
      CREATE (:P {b: 1}), (:P {b: 2})
      """
    When executing query:
      """
      MATCH (p:P) MATCH (q:P)
      MERGE (:M {v: q.b})
      SET q.b = 99
      WITH count(*) AS ignored
      MATCH (m:M) WHERE m.v = 99
      RETURN count(m) AS leaked
      """
    Then the result should be:
      | leaked |
      | 0      |

  Scenario: A FOREACH body's read does not see a later clause's write
    Given an empty graph
    And having executed:
      """
      CREATE (:P {b: 1}), (:P {b: 2})
      """
    When executing query:
      """
      MATCH (p:P) MATCH (q:P)
      FOREACH (x IN [1] | SET p.seen = q.b)
      SET q.b = 99
      WITH count(*) AS ignored
      MATCH (n:P) WHERE n.seen = 99
      RETURN count(n) AS leaked
      """
    Then the result should be:
      | leaked |
      | 0      |

  # The property a SET names can itself be read from a record, so the name is a read like any other.
  Scenario: A property key expression's read does not see a later clause's write
    Given an empty graph
    And having executed:
      """
      CREATE (:P {b: 'one'}), (:P {b: 'two'})
      """
    When executing query:
      """
      MATCH (p:P) MATCH (q:P)
      SET p[q.b] = 1
      SET q.b = 'zzz'
      WITH count(*) AS ignored
      MATCH (n:P) WHERE n.zzz IS NOT NULL
      RETURN count(n) AS leaked
      """
    Then the result should be:
      | leaked |
      | 0      |

  Scenario: A removal's key expression read does not see a later clause's write
    Given an empty graph
    And having executed:
      """
      CREATE (:P {b: 'one', one: 1, zzz: 1}), (:P {b: 'two', two: 1, zzz: 1})
      """
    When executing query:
      """
      MATCH (p:P) MATCH (q:P)
      REMOVE p[q.b]
      SET q.b = 'zzz'
      WITH count(*) AS ignored
      MATCH (n:P) WHERE n.zzz IS NULL
      RETURN count(n) AS leaked
      """
    Then the result should be:
      | leaked |
      | 0      |

  # A procedure's own WHERE is a read of the clause it belongs to, so it answers about the writes of
  # the clauses before it, as the same predicate does anywhere else.
  Scenario: A procedure call's WHERE reads what an earlier clause wrote
    Given an empty graph
    When executing query:
      """
      CREATE (n:L {a: 0})
      WITH n
      SET n.a = 7
      CALL mg.procedures() YIELD name WHERE n.a = 7
      RETURN count(*) > 0 AS any
      """
    Then the result should be:
      | any  |
      | true |
