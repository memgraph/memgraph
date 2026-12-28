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

Feature: ProcedureCall
    Behaviour tests for Memgraph extensions to the CALL procedure clause

    Background:
        Given an empty graph

    Scenario: CALL YIELD WHERE filters results
        When executing query:
            """
            CALL mg.procedures() YIELD name WHERE name = 'mg.procedures'
            RETURN name
            """
        Then the result should be:
            | name            |
            | 'mg.procedures' |
        And no side effects

    Scenario: CALL YIELD WHERE filters out all results
        When executing query:
            """
            CALL mg.procedures() YIELD name WHERE name = 'this.does.not.exist'
            RETURN name
            """
        Then the result should be empty
        And no side effects

    Scenario: CALL YIELD WHERE with aliased field
        When executing query:
            """
            CALL mg.procedures() YIELD name AS proc_name WHERE proc_name = 'mg.procedures'
            RETURN proc_name
            """
        Then the result should be:
            | proc_name       |
            | 'mg.procedures' |
        And no side effects

    Scenario: CALL YIELD star WHERE filters results
        When executing query:
            """
            CALL mg.procedures() YIELD * WHERE name = 'mg.procedures'
            RETURN name
            """
        Then the result should be:
            | name            |
            | 'mg.procedures' |
        And no side effects

    Scenario: WITH aggregates the rows of a write procedure
        When executing query:
            """
            UNWIND ['a', 'a', 'b'] AS s
            CALL example_c.write_procedure(s) YIELD created_vertex AS v
            WITH v.new_property AS p, count(v) AS c
            RETURN p, c
            """
        Then the result should be:
            | p   | c |
            | 'a' | 2 |
            | 'b' | 1 |

    Scenario: WITH LIMIT after a write procedure runs every call
        When executing query:
            """
            UNWIND [1, 2, 3] AS i CALL example_c.write_procedure('v') YIELD created_vertex WITH i LIMIT 1 RETURN i, COUNT { MATCH (n) } AS c
            """
        Then the result should be:
            | i | c |
            | 1 | 3 |

    Scenario: WITH LIMIT after a write procedure in a CALL IN TRANSACTIONS body
        When executing query:
            """
            UNWIND [1, 2, 3] AS i CALL (i) { UNWIND [1, 2] AS j CALL example_c.write_procedure('v') YIELD created_vertex WITH j LIMIT 1 RETURN 1 AS x } IN TRANSACTIONS OF 1 ROWS RETURN count(*) AS rows, COUNT { MATCH (n) } AS c
            """
        Then the result should be:
            | rows | c |
            | 3    | 6 |
