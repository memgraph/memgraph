Feature: Index seeks priced by their work keep their rows

    Scenario: An IN parameter list with a duplicate and a null keeps one row per match
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 2, 2, null, 9] |
            | v | 1                  |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B {q: $v}) WHERE a.p IN $l RETURN a.n AS a, b.n AS b
            """
        Then the result should be:
            | a    | b    |
            | 'a2' | 'b1' |
            | 'a1' | 'b1' |

    Scenario: An IN parameter list with a duplicate and a null keeps one row per match (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 2, 2, null, 9] |
            | v | 1                  |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B {q: $v}) WHERE a.p IN $l RETURN a.n AS a, b.n AS b
            """
        Then the result should be:
            | a    | b    |
            | 'a2' | 'b1' |
            | 'a1' | 'b1' |

    Scenario: An IN parameter list with a duplicate and a null keeps one row per match (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 2, 2, null, 9] |
            | v | 1                  |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B {q: $v}) WHERE a.p IN $l RETURN a.n AS a, b.n AS b
            """
        Then the result should be:
            | a    | b    |
            | 'a2' | 'b1' |
            | 'a1' | 'b1' |

    Scenario: A null IN parameter matches nothing
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | null |
            | v | 1    |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B {q: $v}) WHERE a.p IN $l RETURN a.n AS a
            """
        Then the result should be empty

    Scenario: A null IN parameter matches nothing (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | null |
            | v | 1    |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B {q: $v}) WHERE a.p IN $l RETURN a.n AS a
            """
        Then the result should be empty

    Scenario: A null IN parameter matches nothing (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | null |
            | v | 1    |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B {q: $v}) WHERE a.p IN $l RETURN a.n AS a
            """
        Then the result should be empty

    Scenario: An empty IN parameter matches nothing
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [] |
            | v | 1  |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B {q: $v}) WHERE a.p IN $l RETURN a.n AS a
            """
        Then the result should be empty

    Scenario: An empty IN parameter matches nothing (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [] |
            | v | 1  |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B {q: $v}) WHERE a.p IN $l RETURN a.n AS a
            """
        Then the result should be empty

    Scenario: An empty IN parameter matches nothing (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [] |
            | v | 1  |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B {q: $v}) WHERE a.p IN $l RETURN a.n AS a
            """
        Then the result should be empty

    Scenario: An unwound parameter seeks once per element, duplicates and null included
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 1, 3, null, 9] |
        When executing query:
            """
            UNWIND $l AS x MATCH (a:A {p: x}) RETURN x, a.n AS a
            """
        Then the result should be:
            | x | a    |
            | 1 | 'a1' |
            | 1 | 'a1' |
            | 3 | 'a3' |

    Scenario: An unwound parameter seeks once per element, duplicates and null included (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 1, 3, null, 9] |
        When executing query:
            """
            UNWIND $l AS x MATCH (a:A {p: x}) RETURN x, a.n AS a
            """
        Then the result should be:
            | x | a    |
            | 1 | 'a1' |
            | 1 | 'a1' |
            | 3 | 'a3' |

    Scenario: An unwound parameter seeks once per element, duplicates and null included (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 1, 3, null, 9] |
        When executing query:
            """
            UNWIND $l AS x MATCH (a:A {p: x}) RETURN x, a.n AS a
            """
        Then the result should be:
            | x | a    |
            | 1 | 'a1' |
            | 1 | 'a1' |
            | 3 | 'a3' |

    Scenario: A value carried through WITH seeks a non-unique key
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 2] |
        When executing query:
            """
            UNWIND $l AS x WITH x MATCH (a:A)-[:E]->(b:B) WHERE a.g = x RETURN x, a.n AS a, b.n AS b
            """
        Then the result should be:
            | x | a    | b    |
            | 1 | 'a1' | 'b1' |
            | 1 | 'a2' | 'b1' |
            | 2 | 'a3' | 'b2' |

    Scenario: A value carried through WITH seeks a non-unique key (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 2] |
        When executing query:
            """
            UNWIND $l AS x WITH x MATCH (a:A)-[:E]->(b:B) WHERE a.g = x RETURN x, a.n AS a, b.n AS b
            """
        Then the result should be:
            | x | a    | b    |
            | 1 | 'a1' | 'b1' |
            | 1 | 'a2' | 'b1' |
            | 2 | 'a3' | 'b2' |

    Scenario: A value carried through WITH seeks a non-unique key (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 2] |
        When executing query:
            """
            UNWIND $l AS x WITH x MATCH (a:A)-[:E]->(b:B) WHERE a.g = x RETURN x, a.n AS a, b.n AS b
            """
        Then the result should be:
            | x | a    | b    |
            | 1 | 'a1' | 'b1' |
            | 1 | 'a2' | 'b1' |
            | 2 | 'a3' | 'b2' |

    Scenario: An IN list held in a variable keeps one row per match
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [2, 2] |
        When executing query:
            """
            WITH $l AS xs MATCH (a:A) WHERE a.g IN xs RETURN a.n AS a
            """
        Then the result should be:
            | a    |
            | 'a3' |
            | 'a4' |

    Scenario: An IN list held in a variable keeps one row per match (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [2, 2] |
        When executing query:
            """
            WITH $l AS xs MATCH (a:A) WHERE a.g IN xs RETURN a.n AS a
            """
        Then the result should be:
            | a    |
            | 'a3' |
            | 'a4' |

    Scenario: An IN list held in a variable keeps one row per match (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [2, 2] |
        When executing query:
            """
            WITH $l AS xs MATCH (a:A) WHERE a.g IN xs RETURN a.n AS a
            """
        Then the result should be:
            | a    |
            | 'a3' |
            | 'a4' |

    Scenario: An unknown value on a composite prefix finds a vertex without the second property
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 2] |
        When executing query:
            """
            UNWIND $l AS x MATCH (k:K {f: x}) RETURN k.n AS k
            """
        Then the result should be:
            | k    |
            | 'k1' |
            | 'k2' |
            | 'k3' |

    Scenario: An unknown value on a composite prefix finds a vertex without the second property (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 2] |
        When executing query:
            """
            UNWIND $l AS x MATCH (k:K {f: x}) RETURN k.n AS k
            """
        Then the result should be:
            | k    |
            | 'k1' |
            | 'k2' |
            | 'k3' |

    Scenario: An unknown value on a composite prefix finds a vertex without the second property (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 2] |
        When executing query:
            """
            UNWIND $l AS x MATCH (k:K {f: x}) RETURN k.n AS k
            """
        Then the result should be:
            | k    |
            | 'k1' |
            | 'k2' |
            | 'k3' |

    Scenario: A range bound known only at run time
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [2, null] |
        When executing query:
            """
            UNWIND $l AS x MATCH (a:A) WHERE a.p > x RETURN x, a.n AS a
            """
        Then the result should be:
            | x | a    |
            | 2 | 'a3' |
            | 2 | 'ak' |

    Scenario: A range bound known only at run time (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [2, null] |
        When executing query:
            """
            UNWIND $l AS x MATCH (a:A) WHERE a.p > x RETURN x, a.n AS a
            """
        Then the result should be:
            | x | a    |
            | 2 | 'a3' |
            | 2 | 'ak' |

    Scenario: A range bound known only at run time (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [2, null] |
        When executing query:
            """
            UNWIND $l AS x MATCH (a:A) WHERE a.p > x RETURN x, a.n AS a
            """
        Then the result should be:
            | x | a    |
            | 2 | 'a3' |
            | 2 | 'ak' |

    Scenario: A label disjunction against a seek on the other end
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | v | 2 |
        When executing query:
            """
            MATCH (n:A|K)-[:E]->(b:B {q: $v}) RETURN n.n AS n
            """
        Then the result should be:
            | n    |
            | 'ak' |
            | 'k1' |
            | 'a3' |

    Scenario: A label disjunction against a seek on the other end (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | v | 2 |
        When executing query:
            """
            MATCH (n:A|K)-[:E]->(b:B {q: $v}) RETURN n.n AS n
            """
        Then the result should be:
            | n    |
            | 'k1' |
            | 'ak' |
            | 'a3' |

    Scenario: A label disjunction against a seek on the other end (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | v | 2 |
        When executing query:
            """
            MATCH (n:A|K)-[:E]->(b:B {q: $v}) RETURN n.n AS n
            """
        Then the result should be:
            | n    |
            | 'a3' |
            | 'ak' |
            | 'k1' |

    Scenario: A label disjunction returns a vertex with both labels once
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | p | 5 |
        When executing query:
            """
            MATCH (n:A|K) WHERE n.p = $p RETURN n.n AS n
            """
        Then the result should be:
            | n    |
            | 'ak' |

    Scenario: A label disjunction returns a vertex with both labels once (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | p | 5 |
        When executing query:
            """
            MATCH (n:A|K) WHERE n.p = $p RETURN n.n AS n
            """
        Then the result should be:
            | n    |
            | 'ak' |

    Scenario: A label disjunction returns a vertex with both labels once (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | p | 5 |
        When executing query:
            """
            MATCH (n:A|K) WHERE n.p = $p RETURN n.n AS n
            """
        Then the result should be:
            | n    |
            | 'ak' |

    Scenario: An equality join between two labels
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        When executing query:
            """
            MATCH (a:A), (b:B) WHERE a.p = b.q RETURN a.n AS a, b.n AS b
            """
        Then the result should be:
            | a    | b    |
            | 'a1' | 'b1' |
            | 'a2' | 'b2' |

    Scenario: An equality join between two labels (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        When executing query:
            """
            MATCH (a:A), (b:B) WHERE a.p = b.q RETURN a.n AS a, b.n AS b
            """
        Then the result should be:
            | a    | b    |
            | 'a1' | 'b1' |
            | 'a2' | 'b2' |

    Scenario: An equality join between two labels (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        When executing query:
            """
            MATCH (a:A), (b:B) WHERE a.p = b.q RETURN a.n AS a, b.n AS b
            """
        Then the result should be:
            | a    | b    |
            | 'a1' | 'b1' |
            | 'a2' | 'b2' |

    Scenario: DISTINCT between two query parts
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | g | 1 |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B) WITH DISTINCT b MATCH (b)<-[:E]-(c:A {g: $g}) RETURN b.n AS b, c.n AS c
            """
        Then the result should be:
            | b    | c    |
            | 'b1' | 'a2' |
            | 'b1' | 'a1' |

    Scenario: DISTINCT between two query parts (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | g | 1 |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B) WITH DISTINCT b MATCH (b)<-[:E]-(c:A {g: $g}) RETURN b.n AS b, c.n AS c
            """
        Then the result should be:
            | b    | c    |
            | 'b1' | 'a2' |
            | 'b1' | 'a1' |

    Scenario: DISTINCT between two query parts (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | g | 1 |
        When executing query:
            """
            MATCH (a:A)-[:E]->(b:B) WITH DISTINCT b MATCH (b)<-[:E]-(c:A {g: $g}) RETURN b.n AS b, c.n AS c
            """
        Then the result should be:
            | b    | c    |
            | 'b1' | 'a2' |
            | 'b1' | 'a1' |

    Scenario: A shortest path between two IN parameter lists
        Given an empty graph
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 3] |
            | m | [1, 2] |
        When executing query:
            """
            MATCH p = (a:A)-[:E *BFS ..3]->(b:B) WHERE a.p IN $l AND b.q IN $m RETURN a.n AS a, b.n AS b
            """
        Then the result should be:
            | a    | b    |
            | 'a1' | 'b1' |
            | 'a3' | 'b2' |

    Scenario: A shortest path between two IN parameter lists (indexes :A(p), :A(g), :B(q), :K(f, s))
        Given an empty graph
        And with new index :A(p)
        And with new index :A(g)
        And with new index :B(q)
        And with new index :K(f, s)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 3] |
            | m | [1, 2] |
        When executing query:
            """
            MATCH p = (a:A)-[:E *BFS ..3]->(b:B) WHERE a.p IN $l AND b.q IN $m RETURN a.n AS a, b.n AS b
            """
        Then the result should be:
            | a    | b    |
            | 'a1' | 'b1' |
            | 'a3' | 'b2' |

    Scenario: A shortest path between two IN parameter lists (indexes :A, :B, :K, :A(p), :B(q))
        Given an empty graph
        And with new index :A
        And with new index :B
        And with new index :K
        And with new index :A(p)
        And with new index :B(q)
        And having executed:
            """
            CREATE (a1:A {p: 1, g: 1, n: 'a1'}), (a2:A {p: 2, g: 1, n: 'a2'}), (a3:A {p: 3, g: 2, n: 'a3'}), (a4:A {g: 2, n: 'a4'}),
                   (k1:K {f: 1, s: 1, n: 'k1'}), (k2:K {f: 1, s: 2, n: 'k2'}), (k3:K {f: 2, n: 'k3'}),
                   (ak:A:K {p: 5, f: 3, s: 3, n: 'ak'}),
                   (b1:B {q: 1, n: 'b1'}), (b2:B {q: 2, n: 'b2'}),
                   (a1)-[:E {w: 1}]->(b1), (a2)-[:E {w: 2}]->(b1), (a3)-[:E {w: 3}]->(b2), (k1)-[:E {w: 1}]->(b2), (ak)-[:E {w: 5}]->(b2)
            """
        And parameters are:
            | l | [1, 3] |
            | m | [1, 2] |
        When executing query:
            """
            MATCH p = (a:A)-[:E *BFS ..3]->(b:B) WHERE a.p IN $l AND b.q IN $m RETURN a.n AS a, b.n AS b
            """
        Then the result should be:
            | a    | b    |
            | 'a1' | 'b1' |
            | 'a3' | 'b2' |
