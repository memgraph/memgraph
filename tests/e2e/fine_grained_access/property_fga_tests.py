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

import json
import sys

import common
import pytest


def admin_cursor():
    conn = common.connect(username="admin", password="test")
    return conn.cursor()


def user_cursor():
    conn = common.connect(username="user", password="test")
    return conn.cursor()


def test_return_denied_property_is_null():
    result = common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) RETURN n.ssn AS ssn;")
    assert len(result) == 1
    assert result[0][0] is None


def test_return_allowed_property_is_visible():
    result = common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) RETURN n.name AS name;")
    assert len(result) == 1
    assert result[0][0] == "Alice"


def test_properties_function_includes_denied_key_as_null():
    result = common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) RETURN properties(n) AS props;")
    assert len(result) == 1
    props = result[0][0]
    assert "ssn" in props
    assert props["ssn"] is None
    assert props["name"] == "Alice"


def test_keys_omits_denied_key():
    result = common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) RETURN keys(n) AS k;")
    assert len(result) == 1
    keys = result[0][0]
    assert "name" in keys
    assert "ssn" not in keys


def test_values_omits_denied_key():
    result = common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) RETURN keys(n) AS k, values(n) AS v;")
    assert len(result) == 1
    keys = result[0][0]
    vals = result[0][1]
    assert len(keys) == len(vals)
    assert "name" in keys
    assert "ssn" not in keys
    assert "Alice" in vals
    assert None not in vals


def test_bolt_serialized_node_omits_denied_property():
    result = common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) RETURN n;")
    assert len(result) == 1
    node = result[0][0]
    assert node.properties["name"] == "Alice"
    assert "ssn" not in node.properties


def test_where_on_denied_property_returns_no_rows():
    result = common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) WHERE n.ssn = '123-45-6789' RETURN n;")
    assert len(result) == 0


def test_collect_denied_property_returns_nulls():
    # A denied property reads as Null, and COLLECT keeps Nulls (unlike COUNT/SUM/MAX), so the one
    # Employee row contributes one Null rather than no element at all.
    result = common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) RETURN collect(n.ssn) AS collected;")
    assert len(result) == 1
    assert result[0][0] == [None]


def test_dump_database_omits_denied_property():
    rows = common.execute_and_fetch_all(user_cursor(), "DUMP DATABASE;")
    cypher = "\n".join(row[0] for row in rows)
    assert "Alice" in cypher
    assert "123-45-6789" not in cypher


def test_edge_denied_property_is_null():
    result = common.execute_and_fetch_all(
        user_cursor(),
        "MATCH (:Employee)-[r:WORKS_AT]->(:Company) RETURN r.start_date AS sd, r.secret_code AS sc;",
    )
    assert len(result) == 1
    assert result[0][0] == "2020-01-01"
    assert result[0][1] is None


def test_path_traversal_redacts_denied_property():
    result = common.execute_and_fetch_all(
        user_cursor(),
        "MATCH p = (:Person {name: 'Start'})-[*]->(:Person {name: 'End'}) RETURN nodes(p) AS ns;",
    )
    assert len(result) == 1
    nodes = result[0][0]
    # The path goes Start -> Employee(Alice) -> End
    # Middle node (Employee) should have ssn redacted
    for node in nodes:
        if "Employee" in node.labels:
            assert "ssn" not in node.properties
            assert node.properties["name"] == "Alice"


def test_path_filter_on_denied_property_returns_no_rows():
    result = common.execute_and_fetch_all(
        user_cursor(),
        "MATCH p = (:Person)-[*]->(n:Employee) WHERE n.ssn = '123-45-6789' RETURN p;",
    )
    assert len(result) == 0


def test_derive_strips_denied_property():
    result = common.execute_and_fetch_all(
        user_cursor(),
        """
        MATCH p = (:Person {name: 'Start'})-[:KNOWS]->(:Employee)
        WITH derive(p, {virtualEdgeType: 'V'}) AS g
        UNWIND g.nodes AS n
        WITH n WHERE 'Employee' IN labels(n)
        RETURN keys(n) AS k, n.name AS name, n.ssn AS ssn
        """,
    )
    assert len(result) == 1
    keys = result[0][0]
    assert "name" in keys
    assert "ssn" not in keys
    assert result[0][1] == "Alice"
    assert result[0][2] is None


def test_show_schema_info_omits_denied_properties():
    schema = json.loads(common.execute_and_fetch_all(user_cursor(), "SHOW SCHEMA INFO;")[0][0])
    employee = next(n for n in schema["nodes"] if "Employee" in n["labels"])
    prop_keys = [p["key"] for p in employee["properties"]]
    assert "name" in prop_keys
    assert "ssn" not in prop_keys


def test_show_schema_info_admin_sees_all_properties():
    schema = json.loads(common.execute_and_fetch_all(admin_cursor(), "SHOW SCHEMA INFO;")[0][0])
    employee = next(n for n in schema["nodes"] if "Employee" in n["labels"])
    prop_keys = [p["key"] for p in employee["properties"]]
    assert "name" in prop_keys
    assert "ssn" in prop_keys


def test_admin_sees_all_properties():
    result = common.execute_and_fetch_all(admin_cursor(), "MATCH (n:Employee) RETURN n.ssn AS ssn, n.name AS name;")
    assert len(result) == 1
    assert result[0][0] == "123-45-6789"
    assert result[0][1] == "Alice"


# --- SET PROPERTY (write) permission tests ---


# --- Write-path enforcement tests ---


def test_set_property_denied_throws():
    """SET n.prop fails when user lacks SET PROPERTY permission on that property."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee TO user;")
    common.execute_and_fetch_all(admin, "DENY SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee TO user;")
    try:
        with pytest.raises(Exception, match="(?i)property"):
            common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) SET n.ssn = 'new-ssn';")
    finally:
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee FROM user;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee FROM user;")


def test_set_property_allowed_succeeds():
    """SET n.prop succeeds when user has SET PROPERTY permission."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {name} ON NODES CONTAINING LABELS :Employee TO user;")
    try:
        common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) SET n.name = 'Bob';")
        result = common.execute_and_fetch_all(admin_cursor(), "MATCH (n:Employee) RETURN n.name;")
        assert result[0][0] == "Bob"
    finally:
        # Restore original value
        common.execute_and_fetch_all(admin, "MATCH (n:Employee) SET n.name = 'Alice';")
        common.execute_and_fetch_all(
            admin, "REVOKE SET PROPERTY {name} ON NODES CONTAINING LABELS :Employee FROM user;"
        )


def test_set_property_no_write_rules_denied():
    """SET n.prop fails when no SET PROPERTY rules exist (no rules = no access)."""
    with pytest.raises(Exception, match="(?i)property"):
        common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) SET n.name = 'Bob';")


def test_remove_property_denied_throws():
    """REMOVE n.prop fails when user lacks SET PROPERTY permission."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee TO user;")
    common.execute_and_fetch_all(admin, "DENY SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee TO user;")
    try:
        with pytest.raises(Exception, match="(?i)property"):
            common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) REMOVE n.ssn;")
    finally:
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee FROM user;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee FROM user;")


def test_set_properties_update_denied_property_throws():
    """SET n += {prop: val} fails if any property in the map is denied."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee TO user;")
    common.execute_and_fetch_all(admin, "DENY SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee TO user;")
    try:
        with pytest.raises(Exception, match="(?i)property"):
            common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) SET n += {ssn: '000', name: 'Bob'};")
    finally:
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee FROM user;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee FROM user;")


def test_set_properties_replace_denied_property_throws():
    """SET n = {prop: val} fails if any property being set or removed is denied."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee TO user;")
    common.execute_and_fetch_all(admin, "DENY SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee TO user;")
    try:
        # This replaces all properties. Even though ssn isn't in the new map,
        # it would be removed, which requires write permission.
        with pytest.raises(Exception, match="(?i)property"):
            common.execute_and_fetch_all(user_cursor(), "MATCH (n:Employee) SET n = {name: 'Bob'};")
    finally:
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee FROM user;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee FROM user;")


def test_create_node_denied_property_throws():
    """CREATE with a denied property fails."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee TO user;")
    common.execute_and_fetch_all(admin, "DENY SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee TO user;")
    try:
        with pytest.raises(Exception, match="(?i)property"):
            common.execute_and_fetch_all(user_cursor(), "CREATE (:Employee {name: 'Eve', ssn: '999'});")
    finally:
        # Clean up in case it did get created
        common.execute_and_fetch_all(admin, "MATCH (n:Employee {name: 'Eve'}) DETACH DELETE n;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee FROM user;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee FROM user;")


def test_create_node_allowed_succeeds():
    """CREATE with only allowed properties succeeds."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {name} ON NODES CONTAINING LABELS :Employee TO user;")
    try:
        common.execute_and_fetch_all(user_cursor(), "CREATE (:Employee {name: 'Eve'});")
        result = common.execute_and_fetch_all(admin_cursor(), "MATCH (n:Employee {name: 'Eve'}) RETURN n.name;")
        assert len(result) == 1
        assert result[0][0] == "Eve"
    finally:
        common.execute_and_fetch_all(admin, "MATCH (n:Employee {name: 'Eve'}) DETACH DELETE n;")
        common.execute_and_fetch_all(
            admin, "REVOKE SET PROPERTY {name} ON NODES CONTAINING LABELS :Employee FROM user;"
        )


def test_create_edge_denied_property_throws():
    """CREATE edge with a denied property fails."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {*} ON EDGES OF TYPE :WORKS_AT TO user;")
    common.execute_and_fetch_all(admin, "DENY SET PROPERTY {secret_code} ON EDGES OF TYPE :WORKS_AT TO user;")
    try:
        with pytest.raises(Exception, match="(?i)property"):
            common.execute_and_fetch_all(
                user_cursor(),
                "MATCH (e:Employee {name: 'Alice'}), (c:Company {name: 'Acme'}) "
                "CREATE (e)-[:WORKS_AT {secret_code: 'Y99'}]->(c);",
            )
    finally:
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {*} ON EDGES OF TYPE :WORKS_AT FROM user;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {secret_code} ON EDGES OF TYPE :WORKS_AT FROM user;")


def test_set_edge_property_denied_throws():
    """SET on edge property fails when denied."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {*} ON EDGES OF TYPE :WORKS_AT TO user;")
    common.execute_and_fetch_all(admin, "DENY SET PROPERTY {secret_code} ON EDGES OF TYPE :WORKS_AT TO user;")
    try:
        with pytest.raises(Exception, match="(?i)property"):
            common.execute_and_fetch_all(user_cursor(), "MATCH ()-[r:WORKS_AT]->() SET r.secret_code = 'hacked';")
    finally:
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {*} ON EDGES OF TYPE :WORKS_AT FROM user;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {secret_code} ON EDGES OF TYPE :WORKS_AT FROM user;")


def test_set_edge_property_allowed_succeeds():
    """SET on edge property succeeds when user has SET PROPERTY permission."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {start_date} ON EDGES OF TYPE :WORKS_AT TO user;")
    try:
        common.execute_and_fetch_all(user_cursor(), "MATCH ()-[r:WORKS_AT]->() SET r.start_date = '2025-01-01';")
        result = common.execute_and_fetch_all(admin_cursor(), "MATCH ()-[r:WORKS_AT]->() RETURN r.start_date;")
        assert result[0][0] == "2025-01-01"
    finally:
        common.execute_and_fetch_all(admin, "MATCH ()-[r:WORKS_AT]->() SET r.start_date = '2020-01-01';")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {start_date} ON EDGES OF TYPE :WORKS_AT FROM user;")


def test_merge_node_denied_property_throws():
    """MERGE with a denied property fails."""
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "GRANT SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee TO user;")
    common.execute_and_fetch_all(admin, "DENY SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee TO user;")
    try:
        with pytest.raises(Exception, match="(?i)property"):
            common.execute_and_fetch_all(user_cursor(), "MERGE (n:Employee {name: 'Eve', ssn: '999'});")
    finally:
        common.execute_and_fetch_all(admin, "MATCH (n:Employee {name: 'Eve'}) DETACH DELETE n;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {*} ON NODES CONTAINING LABELS :Employee FROM user;")
        common.execute_and_fetch_all(admin, "REVOKE SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee FROM user;")


def test_role_merge_deny_wins():
    """User PBAC + two roles: deny from one role overrides grant from the other."""
    admin = admin_cursor()
    try:
        # Role A grants READ {salary} on :Employee
        common.execute_and_fetch_all(admin, "CREATE ROLE role_a;")
        common.execute_and_fetch_all(admin, "GRANT READ {salary} ON NODES CONTAINING LABELS :Employee TO ROLE role_a;")
        # Role B denies READ {salary} on :Employee
        common.execute_and_fetch_all(admin, "CREATE ROLE role_b;")
        common.execute_and_fetch_all(admin, "DENY READ {salary} ON NODES CONTAINING LABELS :Employee TO ROLE role_b;")
        # Assign both roles
        common.execute_and_fetch_all(admin, "GRANT ROLE role_a, role_b TO user;")

        result = common.execute_and_fetch_all(
            user_cursor(), "MATCH (n:Employee) RETURN n.name AS name, n.salary AS salary;"
        )
        assert len(result) == 1
        assert result[0][0] == "Alice"  # user's own global GRANT READ {*} covers name
        assert result[0][1] is None  # role_b's per-entity DENY wins over role_a's GRANT
    finally:
        common.execute_and_fetch_all(admin, "REVOKE ROLE role_a, role_b FROM user;")
        common.execute_and_fetch_all(admin, "DROP ROLE role_a;")
        common.execute_and_fetch_all(admin, "DROP ROLE role_b;")


def run_with_roles(role_queries, query):
    """Create roles from (name, [queries]) pairs, assign them all to user, and run query as user."""
    admin = admin_cursor()
    names = ", ".join(name for name, _ in role_queries)
    try:
        for name, queries in role_queries:
            common.execute_and_fetch_all(admin, f"CREATE ROLE {name};")
            for role_query in queries:
                common.execute_and_fetch_all(admin, role_query)
        common.execute_and_fetch_all(admin, f"GRANT ROLE {names} TO user;")
        return common.execute_and_fetch_all(user_cursor(), query)
    finally:
        common.execute_and_fetch_all(admin, f"REVOKE ROLE {names} FROM user;")
        for name, _ in role_queries:
            common.execute_and_fetch_all(admin, f"DROP ROLE {name};")


SALARY = "MATCH (n:Employee) RETURN n.salary AS salary;"
GRANT_SALARY = "GRANT READ {salary} ON NODES CONTAINING LABELS :Employee TO ROLE "
WEAK_DENY_SALARY = "WEAK DENY READ {salary} ON NODES CONTAINING LABELS :Employee TO ROLE "


@pytest.mark.parametrize("reverse", [False, True])
def test_role_merge_grant_overrides_weak_deny(reverse):
    roles = [("worker", [WEAK_DENY_SALARY + "worker;"]), ("ceo", [GRANT_SALARY + "ceo;"])]
    result = run_with_roles(roles[::-1] if reverse else roles, SALARY)
    assert result == [(50000,)]


@pytest.mark.parametrize(
    "deny, grant, query, expected",
    [
        (
            "WEAK DENY READ ON NODES CONTAINING LABELS :Employee TO ROLE worker;",
            "GRANT READ ON NODES CONTAINING LABELS :Employee TO ROLE ceo;",
            "MATCH (n:Employee) RETURN n.name;",
            [("Alice",)],
        ),
        (
            "WEAK DENY READ ON EDGES OF TYPE :WORKS_AT TO ROLE worker;",
            "GRANT READ ON EDGES OF TYPE :WORKS_AT TO ROLE ceo;",
            "MATCH ()-[r:WORKS_AT]->() RETURN r.start_date;",
            [("2020-01-01",)],
        ),
    ],
)
def test_role_merge_grant_overrides_weak_deny_on_entities(deny, grant, query, expected):
    assert run_with_roles([("worker", [deny])], query) == []
    assert run_with_roles([("worker", [deny]), ("ceo", [grant])], query) == expected


def test_role_merge_strong_deny_beats_grant_over_weak_deny():
    result = run_with_roles(
        [
            ("worker", [WEAK_DENY_SALARY + "worker;"]),
            ("ceo", [GRANT_SALARY + "ceo;"]),
            ("auditor", ["STRONG DENY READ {salary} ON NODES CONTAINING LABELS :Employee TO ROLE auditor;"]),
        ],
        SALARY,
    )
    assert result == [(None,)]


def test_role_merge_wildcard_grant_does_not_override_weak_deny():
    result = run_with_roles(
        [
            ("worker", [WEAK_DENY_SALARY + "worker;"]),
            ("ceo", ["GRANT READ {*} ON NODES CONTAINING LABELS :Employee TO ROLE ceo;"]),
        ],
        SALARY,
    )
    assert result == [(None,)]


WEAK_DENY_SALARY_EMPLOYEE_CONTRACTOR = (
    "WEAK DENY READ {salary} ON NODES CONTAINING LABELS :Employee, :Contractor TO ROLE worker;"
)
NAMES_AND_SALARIES = "MATCH (n) WHERE n.name IN ['Alice', 'Bob', 'Carl'] RETURN n.name, n.salary ORDER BY n.name;"


@pytest.fixture
def contractors():
    admin = admin_cursor()
    common.execute_and_fetch_all(admin, "CREATE (:Contractor {name: 'Bob', salary: 1});")
    common.execute_and_fetch_all(admin, "CREATE (:Employee:Contractor {name: 'Carl', salary: 2});")
    yield
    common.execute_and_fetch_all(admin, "MATCH (n:Contractor) DETACH DELETE n;")


@pytest.mark.parametrize(
    "roles, expected",
    [
        (
            [("worker", [WEAK_DENY_SALARY_EMPLOYEE_CONTRACTOR]), ("ceo", [GRANT_SALARY + "ceo;"])],
            [("Alice", 50000), ("Bob", None), ("Carl", None)],
        ),
        (
            [("worker", [WEAK_DENY_SALARY_EMPLOYEE_CONTRACTOR, GRANT_SALARY + "worker;"])],
            [("Alice", None), ("Bob", None), ("Carl", None)],
        ),
        (
            [
                (
                    "payroll",
                    [
                        GRANT_SALARY + "payroll;",
                        "WEAK DENY READ {salary} ON NODES CONTAINING LABELS :Contractor TO ROLE payroll;",
                    ],
                ),
                (
                    "exec_office",
                    [
                        "GRANT READ {salary} ON NODES CONTAINING LABELS :Contractor TO ROLE exec_office;",
                        WEAK_DENY_SALARY + "exec_office;",
                    ],
                ),
            ],
            [("Alice", 50000), ("Bob", 1), ("Carl", None)],
        ),
    ],
)
def test_role_merge_grant_on_other_rule_overrides_weak_deny_per_label(contractors, roles, expected):
    assert run_with_roles(roles, NAMES_AND_SALARIES) == expected


def test_role_merge_grant_on_other_label_rule_overrides_weak_deny_per_label(contractors):
    roles = [
        ("worker", ["WEAK DENY READ ON NODES CONTAINING LABELS :Employee, :Contractor TO ROLE worker;"]),
        ("ceo", ["GRANT READ ON NODES CONTAINING LABELS :Employee TO ROLE ceo;"]),
    ]
    query = "MATCH (n) WHERE n.name IN ['Alice', 'Bob', 'Carl'] RETURN n.name ORDER BY n.name;"
    assert run_with_roles(roles, query) == [("Alice",)]


@pytest.mark.parametrize("with_weak_deny", [False, True])
def test_role_merge_overridden_weak_deny_keeps_strong_wildcard_deny(with_weak_deny):
    roles = [
        ("role_strong", ["DENY READ {*} ON NODES CONTAINING LABELS :Employee TO ROLE role_strong;"]),
        (
            "role_grant",
            ["GRANT READ {salary} ON NODES CONTAINING LABELS :Employee, :Contractor TO ROLE role_grant;"],
        ),
    ]
    if with_weak_deny:
        roles.append(("role_weak", [WEAK_DENY_SALARY + "role_weak;"]))
    assert run_with_roles(roles, SALARY) == [(None,)]


def test_role_merge_global_grant_overrides_global_weak_deny():
    admin = admin_cursor()
    try:
        common.execute_and_fetch_all(admin, "CREATE USER roles_only IDENTIFIED BY 'test';")
        common.execute_and_fetch_all(admin, "GRANT ALL PRIVILEGES TO roles_only;")
        common.execute_and_fetch_all(admin, "GRANT DATABASE * TO roles_only;")
        common.execute_and_fetch_all(admin, "CREATE ROLE worker;")
        common.execute_and_fetch_all(admin, "WEAK DENY READ ON NODES CONTAINING LABELS * TO ROLE worker;")
        common.execute_and_fetch_all(admin, "CREATE ROLE ceo;")
        common.execute_and_fetch_all(
            admin, "GRANT CREATE, READ, UPDATE, DELETE ON NODES CONTAINING LABELS * TO ROLE ceo;"
        )
        common.execute_and_fetch_all(admin, "GRANT CREATE, READ, UPDATE, DELETE ON EDGES OF TYPE * TO ROLE ceo;")
        common.execute_and_fetch_all(admin, "GRANT ROLE worker, ceo TO roles_only;")
        cursor = common.connect(username="roles_only", password="test").cursor()
        assert common.execute_and_fetch_all(cursor, SALARY) == [(50000,)]
    finally:
        common.execute_and_fetch_all(admin, "DROP USER roles_only;")
        common.execute_and_fetch_all(admin, "DROP ROLE worker;")
        common.execute_and_fetch_all(admin, "DROP ROLE ceo;")


def test_show_privileges_shows_weak_deny():
    admin = admin_cursor()
    try:
        common.execute_and_fetch_all(admin, "CREATE ROLE worker;")
        common.execute_and_fetch_all(admin, WEAK_DENY_SALARY + "worker;")
        common.execute_and_fetch_all(admin, "DENY READ {ssn} ON NODES CONTAINING LABELS :Employee TO ROLE worker;")
        rows = common.execute_and_fetch_all(admin, "SHOW PRIVILEGES FOR worker ON MAIN;")
        effective = {privilege: level for privilege, level, _ in rows}
        assert effective["READ {salary} ON NODES CONTAINING LABELS :Employee MATCHING ANY"] == "WEAK DENY"
        assert effective["READ {ssn} ON NODES CONTAINING LABELS :Employee MATCHING ANY"] == "STRONG DENY"
    finally:
        common.execute_and_fetch_all(admin, "DROP ROLE worker;")


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
