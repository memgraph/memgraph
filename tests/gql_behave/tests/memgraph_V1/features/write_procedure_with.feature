Feature: WITH after a write procedure

    Scenario: WITH LIMIT after a write procedure runs every call
        Given an empty graph
        When executing query:
            """
            UNWIND [1, 2, 3] AS i CALL example_c.write_procedure('v') YIELD created_vertex WITH i LIMIT 1 RETURN i, COUNT { MATCH (n) } AS c
            """
        Then the result should be:
            | i | c |
            | 1 | 3 |

    Scenario: WITH ORDER BY after a write procedure sees every call
        Given an empty graph
        When executing query:
            """
            UNWIND ['a', 'b', 'c'] AS s CALL example_c.write_procedure(s) YIELD created_vertex AS v WITH v ORDER BY v.new_property DESC RETURN v.new_property AS p, COUNT { MATCH (n) } AS c
            """
        Then the result should be, in order:
            | p   | c |
            | 'c' | 3 |
            | 'b' | 3 |
            | 'a' | 3 |

    Scenario: WITH LIMIT after a write procedure in a CALL IN TRANSACTIONS body
        Given an empty graph
        When executing query:
            """
            UNWIND [1, 2, 3] AS i CALL (i) { UNWIND [1, 2] AS j CALL example_c.write_procedure('v') YIELD created_vertex WITH j LIMIT 1 RETURN 1 AS x } IN TRANSACTIONS OF 1 ROWS RETURN count(*) AS rows, COUNT { MATCH (n) } AS c
            """
        Then the result should be:
            | rows | c |
            | 3    | 6 |

    Scenario: A reading CALL body after a WITH that follows a write procedure sees every call
        Given an empty graph
        When executing query:
            """
            UNWIND [1, 2, 3] AS i CALL example_c.write_procedure('v') YIELD created_vertex WITH i CALL { MATCH (m) RETURN count(m) AS c } RETURN c
            """
        Then the result should be:
            | c |
            | 3 |
            | 3 |
            | 3 |

    Scenario: The rewrite that the refusal names runs a clause after a write procedure that reads an outer variable
        Given an empty graph
        When executing query:
            """
            UNWIND ['a', 'b'] AS s CALL (*) { CALL example_c.write_procedure(s) YIELD created_vertex AS v RETURN v } WITH v MATCH (n) RETURN v.new_property AS p, count(n) AS c
            """
        Then the result should be:
            | p   | c |
            | 'a' | 2 |
            | 'b' | 2 |
