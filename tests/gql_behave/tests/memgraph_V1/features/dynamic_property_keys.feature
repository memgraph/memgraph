Feature: Dynamic property keys

    Scenario: SET a list element's property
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

    Scenario: Two queries that differ only in the literal key write their own keys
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
