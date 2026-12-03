import os
import subprocess
import time
from pathlib import Path
from typing import Dict, List

import pytest
import yaml
from gqlalchemy import Memgraph, Node
from gqlalchemy import Path as path_gql
from gqlalchemy import Relationship
from mgclient import Node as node_mgclient
from mgclient import Relationship as relationship_mgclient


@pytest.fixture
def db():
    return Memgraph()


class TestConstants:
    ABSOLUTE_TOLERANCE = 1e-3

    EXCEPTION = "exception"
    EXCEPTION_CONTAINS = "exception_contains"
    INPUT_FILE = "input.cyp"
    OUTPUT = "output"
    QUERY = "query"
    RETRIES = "retries"
    RETRY_DELAY_SEC = 5
    TEST_FILE = "test.yml"
    FILENAME_PLACEHOLDER = "_file"
    TEST_MODULE_DIR_SUFFIX = "_test"
    TEST_GROUP_DIR_SUFFIX = "_group"

    ONLINE_TEST_E2E_SETUP = "setup"
    ONLINE_TEST_E2E_CLEANUP = "cleanup"
    ONLINE_TEST_E2E_INPUT_QUERIES = "queries"
    ONLINE_TEST_SUBDIR_PREFIX = "test_online"

    EXPORT_TEST_E2E_NODES = "nodes"
    EXPORT_TEST_E2E_RELATIONSHIPS = "relationships"
    EXPORT_TEST_E2E_INPUT_QUERIES = "queries"
    EXPORT_TEST_E2E_EXPORT_QUERY = "export"
    EXPORT_TEST_E2E_IMPORT_QUERY = "import"
    EXPORT_TEST_E2E_PLACEHOLDER_FILENAME = "_exportfile"
    EXPORT_TEST_E2E_OUTPUT_FILE = "/home/memgraph/_exported_data"
    EXPORT_TEST_SUBDIR_PREFIX = "test_export"
    STANDALONE_TEST_PREFIX = "test_"
    STANDALONE_TEST_SUFFIX = ".py"


def _node_to_dict(data):
    labels = data.labels if hasattr(data, "labels") else (data._labels if isinstance(data, Node) else [])
    properties = data.properties if hasattr(data, "properties") else data._properties
    return {"labels": list(labels), "properties": properties}


def _relationship_to_dict(data):
    label = data.type if hasattr(data, "type") else (data._type if isinstance(data, Relationship) else "")
    properties = data.properties if hasattr(data, "properties") else data._properties
    return {"label": label, "properties": properties}


def _path_to_dict(data):
    nodes = data.nodes if hasattr(data, "nodes") else data._nodes
    relationships = data.relationships if hasattr(data, "relationships") else data._relationships
    return {
        "nodes": [_node_to_dict(node) for node in nodes],
        "relationships": [_relationship_to_dict(relationship) for relationship in relationships],
    }


def _replace(data, match_classes):
    if isinstance(data, dict):
        return {k: _replace(v, match_classes) for k, v in data.items()}
    elif isinstance(data, list):
        return [_replace(i, match_classes) for i in data]
    elif isinstance(data, float):
        return pytest.approx(data, abs=TestConstants.ABSOLUTE_TOLERANCE)
    elif isinstance(data, node_mgclient) or isinstance(data, Node):
        return _node_to_dict(data)
    elif isinstance(data, relationship_mgclient) or isinstance(data, Relationship):
        return _relationship_to_dict(data)
    elif isinstance(data, path_gql):
        return _path_to_dict(data)
    else:
        return _node_to_dict(data) if isinstance(data, match_classes) else data


def _replace_filename(query: str, dir: Path):
    return query.replace(TestConstants.FILENAME_PLACEHOLDER, "/".join([str(dir), "file"]))


def prepare_tests():
    """
    Fetch all the tests in the testing folders, and prepare them for execution
    """
    tests = []

    test_path = Path().cwd()

    for module_test_dir in test_path.iterdir():
        if not module_test_dir.is_dir() or not module_test_dir.name.endswith(TestConstants.TEST_MODULE_DIR_SUFFIX):
            continue

        for test_or_group_dir in module_test_dir.iterdir():
            # Standalone Python test scripts (test_*.py)
            if (
                test_or_group_dir.is_file()
                and test_or_group_dir.name.startswith(TestConstants.STANDALONE_TEST_PREFIX)
                and test_or_group_dir.name.endswith(TestConstants.STANDALONE_TEST_SUFFIX)
            ):
                tests.append(
                    pytest.param(
                        test_or_group_dir,
                        id=f"{module_test_dir.stem}-{test_or_group_dir.stem}",
                    )
                )
                continue

            if not test_or_group_dir.is_dir():
                continue

            if test_or_group_dir.name.startswith(".") or test_or_group_dir.name == "__pycache__":
                continue

            if test_or_group_dir.name.endswith(TestConstants.TEST_GROUP_DIR_SUFFIX):
                for test_dir in test_or_group_dir.iterdir():
                    if not test_dir.is_dir():
                        continue

                    if test_dir.name.startswith(".") or test_dir.name == "__pycache__":
                        continue

                    tests.append(
                        pytest.param(
                            test_dir,
                            id=f"{module_test_dir.stem}-{test_or_group_dir.stem}-{test_dir.stem}",
                        )
                    )
            else:
                tests.append(
                    pytest.param(
                        test_or_group_dir,
                        id=f"{module_test_dir.stem}-{test_or_group_dir.stem}",
                    )
                )
    return tests


tests = prepare_tests()


def _load_yaml(path: Path) -> Dict:
    """
    Load YAML based file in Python dictionary.
    """
    file_handle = path.open("r")
    return yaml.load(file_handle, Loader=yaml.Loader)


def _execute_cyphers(input_cyphers: List[str], db: Memgraph):
    """
    Execute commands against Memgraph
    """
    for query in input_cyphers:
        db.execute(query)


def _fetch_with_retries(query: str, db: Memgraph, retries: int) -> List:
    """
    Run a read query, retrying on failure. Tests that depend on an external service opt in with `retries`.
    """
    for attempt in range(retries + 1):
        try:
            return list(db.execute_and_fetch(query))
        except Exception as e:
            if attempt == retries:
                raise
            print(f"Query failed (attempt {attempt + 1}/{retries + 1}), retrying: {e}")
            time.sleep(TestConstants.RETRY_DELAY_SEC * (attempt + 1))


def _run_test(test_dict: Dict, db: Memgraph):
    """
    Run queries on Memgraph and compare them to expected results stored in test_dict
    """
    test_query = test_dict[TestConstants.QUERY]
    output_test = TestConstants.OUTPUT in test_dict
    exception_test = TestConstants.EXCEPTION in test_dict or TestConstants.EXCEPTION_CONTAINS in test_dict

    if not (output_test ^ exception_test):
        pytest.fail("Test file has no valid format.")

    if output_test:
        result_query = _fetch_with_retries(test_query, db, test_dict.get(TestConstants.RETRIES, 0))

        result = _replace(result_query, Node)

        expected = test_dict[TestConstants.OUTPUT]

        assert result == expected

    if exception_test:
        # `exception` only asserts that something was raised -- the many tests using it predate any
        # message being pinned, and their expected strings have drifted. `exception_contains` opts a
        # test in to also checking the message, so a test named after one guard cannot pass because a
        # different one happened to fire.
        with pytest.raises(Exception) as exc_info:
            db.execute(test_query)

        expected_message = test_dict.get(TestConstants.EXCEPTION_CONTAINS)
        if expected_message is not None:
            assert expected_message.strip() in str(exc_info.value)


def _get_nodes_and_relationships(nodes_query: str, relationships_query: str, db: Memgraph):
    return (
        list(db.execute_and_fetch(nodes_query)),
        list(db.execute_and_fetch(relationships_query)),
    )


def _test_export(test_dir: Path, db: Memgraph):
    """
    Testing export modules.
    """

    test_name = test_dir.name
    output_file = f"{TestConstants.EXPORT_TEST_E2E_OUTPUT_FILE}_{test_name}"

    input_dict = _load_yaml(test_dir.joinpath(TestConstants.INPUT_FILE))

    queries = input_dict.get(TestConstants.EXPORT_TEST_E2E_INPUT_QUERIES, None)
    db.execute(queries)

    nodes_query = input_dict.get(TestConstants.EXPORT_TEST_E2E_NODES, None)
    relationships_query = input_dict.get(TestConstants.EXPORT_TEST_E2E_RELATIONSHIPS, None)

    old_nodes, old_relationships = _get_nodes_and_relationships(nodes_query, relationships_query, db)

    test_dict = _load_yaml(test_dir.joinpath(TestConstants.TEST_FILE))
    export_query = test_dict[TestConstants.EXPORT_TEST_E2E_EXPORT_QUERY].replace(
        TestConstants.EXPORT_TEST_E2E_PLACEHOLDER_FILENAME,
        "".join(["'", output_file, "'"]),
    )
    import_query = test_dict[TestConstants.EXPORT_TEST_E2E_IMPORT_QUERY].replace(
        TestConstants.EXPORT_TEST_E2E_PLACEHOLDER_FILENAME,
        "".join(["'", output_file, "'"]),
    )

    db.execute(export_query)
    db.execute("MATCH (n) DETACH DELETE n;")
    db.execute(import_query)

    new_nodes, new_relationships = _get_nodes_and_relationships(nodes_query, relationships_query, db)

    assert _replace(old_nodes, Node) == _replace(new_nodes, Node)
    assert _replace(old_relationships, Relationship) == _replace(new_relationships, Relationship)


def _test_static(test_dir: Path, db: Memgraph):
    """
    Testing static modules.
    """
    input_cyphers = [
        _replace_filename(query, test_dir)
        for query in test_dir.joinpath(TestConstants.INPUT_FILE).open("r").readlines()
    ]
    _execute_cyphers(input_cyphers, db)

    test_dict = _load_yaml(test_dir.joinpath(TestConstants.TEST_FILE))
    test_dict[TestConstants.QUERY] = _replace_filename(test_dict[TestConstants.QUERY], test_dir)
    _run_test(test_dict, db)


def _test_online(test_dir: Path, db: Memgraph):
    """
    Testing online modules. Checkpoint testing
    """
    checkpoint_input = _load_yaml(test_dir.joinpath(TestConstants.INPUT_FILE))
    checkpoint_test_dicts = _load_yaml(test_dir.joinpath(TestConstants.TEST_FILE))

    setup_cyphers = checkpoint_input.get(TestConstants.ONLINE_TEST_E2E_SETUP, None)
    checkpoint_input_cyphers = checkpoint_input[TestConstants.ONLINE_TEST_E2E_INPUT_QUERIES]
    cleanup_cyphers = checkpoint_input.get(TestConstants.ONLINE_TEST_E2E_CLEANUP, None)

    # Run optional setup queries
    if setup_cyphers:
        _execute_cyphers(setup_cyphers.splitlines(), db)

    try:
        # Execute cypher queries and compare them with results
        for input_cyphers_raw, test_dict in zip(checkpoint_input_cyphers, checkpoint_test_dicts):
            input_cyphers = input_cyphers_raw.splitlines()
            _execute_cyphers(input_cyphers, db)
            _run_test(test_dict, db)
    finally:
        # Run optional cleanup queries
        if cleanup_cyphers:
            _execute_cyphers(cleanup_cyphers.splitlines(), db)


def _test_standalone(test_file: Path):
    """
    Run a self-contained Python test script via pytest subprocess.
    These scripts manage their own connections and cleanup.
    """
    result = subprocess.run(
        ["python3", "-m", "pytest", str(test_file), "-v"],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        pytest.fail(f"Standalone test {test_file.name} failed:\n" f"{result.stdout}\n{result.stderr}")


@pytest.mark.parametrize("test_dir", tests)
def test_end2end(test_dir: Path, db: Memgraph):
    # Standalone Python test scripts run in a subprocess
    if test_dir.is_file() and test_dir.suffix == ".py":
        _test_standalone(test_dir)
        return

    db.drop_database()

    if test_dir.name.startswith(TestConstants.EXPORT_TEST_SUBDIR_PREFIX):
        _test_export(test_dir, db)
    elif test_dir.name.startswith(TestConstants.ONLINE_TEST_SUBDIR_PREFIX):
        _test_online(test_dir, db)
    else:
        _test_static(test_dir, db)

    # Clean database once testing module is finished
    db.drop_database()
    db.drop_indexes()
    db.ensure_constraints([])
