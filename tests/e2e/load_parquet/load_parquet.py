# Copyright 2025 Memgraph Ltd.
#
# Use of this software is governed by the Business Source License
# included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
# License, and you may not use this file except in compliance with the Business Source License.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0, included in the file
# licenses/APL.txt.

import multiprocessing
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from common import connect, execute_and_fetch_all, get_file_path

# Long enough that a slow machine still gets the transfer under way before the abort is due, since
# an abort landing first would prove nothing about a download.
QUERY_TIMEOUT_SECONDS = 5
TRICKLE_STEP_BYTES = 8
TRICKLE_STEP_SECONDS = 0.25


def _serve_until_released(body: bytes, ports, sent, release):
    """Announces the length of `body`, hands over a fraction of it, then stops sending."""
    # Far short of the announced length, so no amount of waiting completes the transfer.
    limit = len(body) // 2

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                while sent.value < limit and not release.is_set():
                    chunk = body[sent.value : sent.value + TRICKLE_STEP_BYTES]
                    self.wfile.write(chunk)
                    self.wfile.flush()
                    sent.value += len(chunk)
                    time.sleep(TRICKLE_STEP_SECONDS)
                release.wait()
            except (BrokenPipeError, ConnectionResetError):
                pass  # the client gave up, which is what this test is about

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    ports.put(server.server_port)
    server.serve_forever()


def serve_a_transfer_that_never_finishes(body: bytes):
    """Starts the server of `_serve_until_released` in a process of its own.

    Returns the process, its port, an event that releases the held connection, and a count of the
    bytes handed over.
    """
    ports = multiprocessing.Queue()
    sent = multiprocessing.Value("i", 0)
    release = multiprocessing.Event()
    server = multiprocessing.Process(target=_serve_until_released, args=(body, ports, sent, release), daemon=True)
    server.start()
    return server, ports.get(timeout=30), release, sent


def _load_and_report(url: str, outcome):
    try:
        cursor = connect(host="localhost", port=7687).cursor()
        execute_and_fetch_all(cursor, f"LOAD PARQUET FROM '{url}' AS row CREATE (n:N {{id: row.id}})")
        outcome.put(("completed", ""))
    except Exception as e:
        outcome.put(("error", str(e)))


def test_a_download_that_cannot_finish_is_stopped_by_an_abort():
    with open(get_file_path("nodes_100.parquet"), "rb") as fixture:
        body = fixture.read()
    server, port, release, sent = serve_a_transfer_that_never_finishes(body)
    url = f"http://127.0.0.1:{port}/nodes_100.parquet"

    cursor = connect(host="localhost", port=7687).cursor()
    previous_timeout = dict(execute_and_fetch_all(cursor, "SHOW DATABASE SETTINGS"))["query.timeout"]
    execute_and_fetch_all(cursor, f"SET DATABASE SETTING 'query.timeout' TO '{QUERY_TIMEOUT_SECONDS}'")

    # The client blocks in a driver call that holds the interpreter lock for as long as the load
    # runs, so this waits on a process rather than a thread. A thread would leave nothing here able
    # to run, including the wait meant to bound it.
    outcome = multiprocessing.Queue()
    loader = multiprocessing.Process(target=_load_and_report, args=(url, outcome), daemon=True)
    loader.start()
    try:
        # The transfer is checked for an abort as it runs, so the load ends on the query timeout
        # rather than on the bytes it is waiting for, which never arrive.
        loader.join(timeout=60.0)
        assert not loader.is_alive(), "the load kept waiting on a transfer that can never finish"
        assert sent.value > 0, "the download never reached the server"
        result, message = outcome.get(timeout=10.0)
        assert result == "error", f"expected the load to fail, got {result}"
        assert "abort" in message.lower(), message
    finally:
        release.set()
        loader.terminate()
        loader.join(timeout=10.0)
        server.terminate()
        server.join(timeout=10.0)
        execute_and_fetch_all(cursor, f"SET DATABASE SETTING 'query.timeout' TO '{previous_timeout}'")
        execute_and_fetch_all(cursor, "MATCH (n) DETACH DELETE n")


def test_non_existing_file_err_ms():
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = "load parquet from 'nonexisting' as row return row limit 1"
    try:
        execute_and_fetch_all(cursor, load_query)
    except Exception as e:
        assert str(e) == "Failed to open local file 'nonexisting'. [errno 2] No such file or directory."


def test_aws_settings():
    cursor = connect(host="localhost", port=7687).cursor()
    aws_region_key = "aws.region"
    aws_access_key = "aws.access_key"
    aws_secret_key = "aws.secret_key"

    settings = dict(execute_and_fetch_all(cursor, "show database settings"))
    assert aws_region_key in settings
    assert aws_access_key in settings
    assert aws_secret_key in settings

    execute_and_fetch_all(cursor, f"set database setting '{aws_region_key}' to 'eu-west-1'")
    execute_and_fetch_all(cursor, f"set database setting '{aws_access_key}' to 'acc_key'")
    execute_and_fetch_all(cursor, f"set database setting '{aws_secret_key}' to 'secret_key'")

    settings = dict(execute_and_fetch_all(cursor, "show database settings"))
    assert settings[aws_region_key] == "eu-west-1"
    assert settings[aws_access_key] == "acc_key"
    assert settings[aws_secret_key] == "secret_key"


def test_small_file_nodes():
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = f"LOAD PARQUET FROM '{get_file_path('nodes_100.parquet')}' AS row CREATE (n:N {{id: row.id, name: row.name, age: row.age, city: row.city}})"
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n) return count(n)")[0][0] == 100
    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_small_file_edges():
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = f"LOAD PARQUET FROM '{get_file_path('nodes_100.parquet')}' AS row CREATE (n:Person {{id: row.id, name: row.name, age: row.age, city: row.city}})"
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n) return count(n)")[0][0] == 100
    load_query = f"LOAD PARQUET FROM '{get_file_path('edges_100.parquet')}' AS row MATCH (a:Person {{id: row.START_ID}}) MATCH (b:Person {{id: row.END_ID}}) CREATE (a)-[r:KNOWS {{type: row.TYPE, since: row.since, strength: row.strength}}]->(b);"
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n)-[e]->(m) return count (e)")[0][0] == 100
    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_null_nodes():
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = f"LOAD PARQUET FROM '{get_file_path('nodes_with_nulls.parquet')}' AS row CREATE (n:N {{id: row.id, name: row.name, age: row.age, city: row.city}});"
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n) return count(n)")[0][0] == 50
    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_null_edges():
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = f"LOAD PARQUET FROM '{get_file_path('nodes_with_nulls.parquet')}' AS row CREATE (n:Person {{id: row.id, name: row.name, age: row.age, city: row.city}});"
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n) return count(n)")[0][0] == 50
    load_query = f"LOAD PARQUET FROM '{get_file_path('edges_with_nulls.parquet')}' AS row MATCH (a:Person {{id: row.START_ID}}) MATCH (b:Person {{id: row.END_ID}}) CREATE (a)-[r:KNOWS {{type: row.TYPE, since: row.since, strength: row.strength}}]->(b);"
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n)-[e]->(m) return count (e)")[0][0] == 30
    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_numeric_types():
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = (
        f"LOAD PARQUET FROM '{get_file_path('nodes_numeric.parquet')}' AS row CREATE (n:Person {{id: row.id, age_int64: row.age_int64, score_int32: row.score_int32, level_int16: row.level_int16,"
        f"rank_int8: row.rank_int8, points_uint64: row.points_uint64, coins_uint32: row.coins_uint32, badges_uint16: row.badges_uint16, lives_uint8: row.lives_uint8, weight_double: row.weight_double, height_float: row.height_float,"
        f"ratio_half: row.ratio_half, price_decimal32: row.price_decimal32, balance_decimal64: row.balance_decimal64, precision_decimal128: row.precision_decimal128, huge_decimal256: row.huge_decimal256}});"
    )
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n) return count(n)")[0][0] == 100
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.id)")[0][0] == "INTEGER"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.age_int64)")[0][0] == "INTEGER"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.score_int32)")[0][0] == "INTEGER"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.level_int16)")[0][0] == "INTEGER"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.rank_int8)")[0][0] == "INTEGER"
    assert (
        execute_and_fetch_all(cursor, "match (n) return valueType(n.points_uint64)")[0][0] == "INTEGER"
    )  # With static cast in the code
    assert (
        execute_and_fetch_all(cursor, "match (n) return valueType(n.coins_uint32)")[0][0] == "INTEGER"
    )  # With static cast in the code
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.badges_uint16)")[0][0] == "INTEGER"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.lives_uint8)")[0][0] == "INTEGER"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.weight_double)")[0][0] == "FLOAT"
    assert (
        execute_and_fetch_all(cursor, "match (n) return valueType(n.height_float)")[0][0] == "FLOAT"
    )  # MG doesn't support floats
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.ratio_half)")[0][0] == "FLOAT"
    # Test decimal types - they should be converted to FLOAT in Memgraph
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.price_decimal32)")[0][0] == "FLOAT"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.balance_decimal64)")[0][0] == "FLOAT"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.precision_decimal128)")[0][0] == "FLOAT"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.huge_decimal256)")[0][0] == "FLOAT"

    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_fixed_size_binary_type():
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = (
        f"LOAD PARQUET FROM '{get_file_path('fixed_size_binary.parquet')}' AS row "
        "CREATE (n:Person {id: row.id, fixed_binary: row.fixed_binary})"
    )
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.fixed_binary)")[0][0] == "STRING"
    assert (
        execute_and_fetch_all(cursor, "match (n) where n.fixed_binary is not null return count(distinct n.fixed_binary)")[0][0]
        == 3
    )
    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_temporal_types():
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = (
        f"LOAD PARQUET FROM '{get_file_path('nodes_temporal.parquet')}' AS row CREATE (n:N {{id: row.id, name: row.name, registration_date64: row.registration_date64, "
        f"birth_date32: row.birth_date32, exact_time32_ms: row.exact_time32_ms, precise_time64_us: row.precise_time64_us, ultra_precise_time64_ns: row.ultra_precise_time64_ns, "
        f"last_login_timestamp: row.last_login_timestamp, session_duration_ms: row.session_duration_ms}});"
    )
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n) return count(n)")[0][0] == 100
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.birth_date32)")[0][0] == "DATE"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.registration_date64)")[0][0] == "DATE"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.exact_time32_ms)")[0][0] == "LOCAL_TIME"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.precise_time64_us)")[0][0] == "LOCAL_TIME"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.ultra_precise_time64_ns)")[0][0] == "LOCAL_TIME"
    assert (
        execute_and_fetch_all(cursor, "match (n) return valueType(n.last_login_timestamp)")[0][0] == "LOCAL_DATE_TIME"
    )
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.session_duration_ms)")[0][0] == "DURATION"
    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_collection_types():
    cursor = connect(host="localhost", port=7687).cursor()
    # Test simple collections first
    load_query = (
        f"LOAD PARQUET FROM '{get_file_path('nodes_collections_simple.parquet')}' AS row "
        f"CREATE (n:Collection {{id: row.id, name: row.name, numbers: row.numbers_list, "
        f"tags: row.tags_list, properties: row.properties_map}})"
    )
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n) return count(n)")[0][0] == 100

    # Check that lists are loaded as LIST type
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.numbers)")[0][0] == "LIST"
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.tags)")[0][0] == "LIST"

    # Check that maps are loaded as MAP type
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.properties)")[0][0] == "MAP"

    # Verify we can query list elements
    result = execute_and_fetch_all(cursor, "match (n) where n.id = 1 return n.numbers[0]")
    assert result[0][0] is not None  # Should have at least one element

    # Verify we can query map values
    result = execute_and_fetch_all(cursor, "match (n) where n.id = 1 return n.properties.theme")
    assert result[0][0] is not None  # Should have theme property

    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_complex_collection_types():
    cursor = connect(host="localhost", port=7687).cursor()
    # Test complex collections with nested structures
    load_query = (
        f"LOAD PARQUET FROM '{get_file_path('nodes_collections.parquet')}' AS row "
        f"CREATE (n:ComplexCollection {{id: row.id, name: row.name, "
        f"favorite_numbers: row.favorite_numbers, tags: row.tags, scores: row.scores, "
        f"matrix: row.matrix_2d, settings: row.settings, metadata: row.metadata, "
        f"preferences: row.preferences}})"
    )
    execute_and_fetch_all(cursor, load_query)
    assert execute_and_fetch_all(cursor, "match (n) return count(n)")[0][0] == 100

    # Check nested list (list of lists)
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.matrix)")[0][0] == "LIST"

    # Check map with list values
    assert execute_and_fetch_all(cursor, "match (n) return valueType(n.preferences)")[0][0] == "MAP"

    # Verify we can access nested list elements
    result = execute_and_fetch_all(cursor, "match (n) where n.id = 1 return n.matrix[0][0]")
    assert result[0][0] is not None  # Should have nested element

    # Verify map with string values
    result = execute_and_fetch_all(cursor, "match (n) where n.id = 1 return n.metadata.country")
    assert result[0][0] is not None  # Should have country in metadata

    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_small_file_nodes_with_limit():
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = f"LOAD PARQUET FROM '{get_file_path('nodes_100.parquet')}' AS row CREATE (n:N {{id: row.id, name: row.name, age: row.age, city: row.city}}) RETURN n LIMIT 1"
    execute_and_fetch_all(cursor, load_query)
    execute_and_fetch_all(cursor, "match (n) detach delete n")


def test_out_of_range_temporal_does_not_crash():
    # Regression test: 'time_overflow.parquet' has a TIME64[us] column whose second value is 24h (86400000000 us),
    # which is out of LocalTime's [0h, 24h) range. Converting it throws temporal::InvalidArgumentException inside the
    # reader's background prefetcher thread. That exception used to escape the thread's top-level function and call
    # std::terminate, crashing the whole server. It must instead surface as a regular query error, and the server must
    # keep serving.
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = f"LOAD PARQUET FROM '{get_file_path('time_overflow.parquet')}' AS row RETURN row.col_time64_us;"
    with pytest.raises(Exception) as exc_info:
        execute_and_fetch_all(cursor, load_query)
    assert "Error while loading PARQUET file" in str(exc_info.value)

    # The server must still be alive (it did not std::terminate): a fresh connection can run a query.
    liveness_cursor = connect(host="localhost", port=7687).cursor()
    assert execute_and_fetch_all(liveness_cursor, "RETURN 1 AS ok;")[0][0] == 1


# One fixture per unit->microseconds multiply, since the reader converts a batch column-by-column and throws on the
# first bad column: 'ms' exercises the TIMESTAMP[ms] x1000 path, 's' the DURATION[s] x1000000 path. Each file's second
# value overflows int64 when scaled to microseconds.
@pytest.mark.parametrize("fixture", ["temporal_overflow_ms.parquet", "temporal_overflow_s.parquet"])
def test_temporal_unit_overflow_errors_cleanly(fixture):
    # Regression test: the unit->microseconds conversion used to overflow silently (signed overflow UB) and store a
    # bogus value; it must instead raise a clear error, and the server must keep serving.
    cursor = connect(host="localhost", port=7687).cursor()
    load_query = f"LOAD PARQUET FROM '{get_file_path(fixture)}' AS row RETURN row;"
    with pytest.raises(Exception) as exc_info:
        execute_and_fetch_all(cursor, load_query)
    assert "does not fit into the supported microsecond range" in str(exc_info.value)

    liveness_cursor = connect(host="localhost", port=7687).cursor()
    assert execute_and_fetch_all(liveness_cursor, "RETURN 1 AS ok;")[0][0] == 1


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-rA"]))
