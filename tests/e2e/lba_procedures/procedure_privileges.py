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

import sys

import pytest
from common import *

NOT_AUTHORIZED_IDENTIFIER = "not authorized"
AUTHORIZATION_ERROR_IDENTIFIER = "AuthorizationError"

declared_query = "CALL required_privileges.declared() YIELD ok RETURN ok;"
checked_query = "CALL required_privileges.checked() YIELD ok RETURN ok;"
checked_with_path_query = "CALL required_privileges.checked('/tmp/file') YIELD ok RETURN ok;"
checked_function_query = "RETURN required_privileges.checked_function() AS ok;"
checked_function_with_path_query = "RETURN required_privileges.checked_function('/tmp/file') AS ok;"


def reset_privileges() -> mgclient.Cursor:
    admin_cursor = connect(username="admin", password="test").cursor()
    execute_and_fetch_all(admin_cursor, "REVOKE READ_FILE, MODULE_WRITE FROM user;")
    return admin_cursor


def as_user(query: str):
    # A session keeps the privileges it authenticated with, so each call gets a session of its own.
    return execute_and_fetch_all(connect(username="user", password="test").cursor(), query)


def test_declared_privilege_is_required_to_call_the_procedure():
    admin_cursor = reset_privileges()

    with pytest.raises(mgclient.DatabaseError, match=NOT_AUTHORIZED_IDENTIFIER):
        as_user(declared_query)

    execute_and_fetch_all(admin_cursor, "GRANT READ_FILE TO user;")

    assert as_user(declared_query) == [(True,)]


@pytest.mark.parametrize(
    "plain_query, path_query",
    [(checked_query, checked_with_path_query), (checked_function_query, checked_function_with_path_query)],
)
def test_checked_privilege_is_required_only_for_the_arguments_that_need_it(plain_query, path_query):
    admin_cursor = reset_privileges()

    assert as_user(plain_query) == [(True,)]
    with pytest.raises(mgclient.DatabaseError, match=AUTHORIZATION_ERROR_IDENTIFIER):
        as_user(path_query)

    execute_and_fetch_all(admin_cursor, "GRANT READ_FILE TO user;")

    assert as_user(path_query) == [(True,)]


@pytest.mark.parametrize("query", ["CALL mg.load('required_privileges');", "CALL mg.load_all();"])
def test_loading_modules_requires_module_write(query):
    admin_cursor = reset_privileges()

    with pytest.raises(mgclient.DatabaseError, match=NOT_AUTHORIZED_IDENTIFIER):
        as_user(query)

    execute_and_fetch_all(admin_cursor, "GRANT MODULE_WRITE TO user;")

    as_user(query)


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
