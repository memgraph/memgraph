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

    Scenario: WITH LIMIT after a write procedure in a CALL IN TRANSACTIONS body
        Given an empty graph
        When executing query:
            """
            UNWIND [1, 2, 3] AS i CALL (i) { UNWIND [1, 2] AS j CALL example_c.write_procedure('v') YIELD created_vertex WITH j LIMIT 1 RETURN 1 AS x } IN TRANSACTIONS OF 1 ROWS RETURN count(*) AS rows, COUNT { MATCH (n) } AS c
            """
        Then the result should be:
            | rows | c |
            | 3    | 6 |
