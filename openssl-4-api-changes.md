# OpenSSL 4.x: API changes required in `src/`

Scope: the Memgraph sources under `src/` that call OpenSSL directly, plus the
Boost.Asio SSL headers those sources include. Packaging, licensing, FIPS
validation and Conan dependencies that link OpenSSL internally (mgclient,
NuRaft, Pulsar, AWS SDK, libcurl, ...) are out of scope here.

Baseline: Memgraph currently pins `openssl/3.0.18` (`conanfile.py`) and compiles
with `-Wno-error=deprecated-declarations` (`CMakeLists.txt`), so deprecated
but still-present APIs warn rather than fail.

References used: the 4.0 branch [CHANGES.md](https://github.com/openssl/openssl/blob/openssl-4.0/CHANGES.md)
(section "Changes between 3.6 and 4.0"), the 4.0 public headers, and the
[OpenSSL 4.0 manual](https://docs.openssl.org/4.0/). The general upgrade guide
is [ossl-guide-migration(7)](https://docs.openssl.org/4.0/man7/ossl-guide-migration/).

## Summary

Nothing in `src/` calls an API that 4.0 removed. Every function, macro and
type Memgraph uses is still declared in the 4.0 headers, so the expected
outcome is that `src/` compiles against 4.0 unchanged. The items below are
the places that rely on compatibility macros or pre-1.1.0 code paths, which
are worth cleaning up as part of the move, and the behavioural changes that
affect how the code runs.

| File | What it uses | 4.0 status | Action |
|---|---|---|---|
| `src/communication/init.cpp:155-158` | `SSL_library_init`, `OpenSSL_add_ssl_algorithms`, `SSL_load_error_strings`, `ERR_load_crypto_strings` | Compatibility macros, kept under `#ifndef OPENSSL_NO_DEPRECATED_1_1_0` | Replace with `OPENSSL_init_ssl()` or delete |
| `src/communication/init.cpp:43-70` | `CRYPTO_num_locks`, `CRYPTO_set_locking_callback`, `CRYPTO_set_id_callback`, `CRYPTO_LOCK` | Dead code behind `OPENSSL_VERSION_NUMBER < 0x10100000L` | Delete the pre-1.1.0 branch |
| `src/communication/context.cpp:40-42` | `SSLv23_client_method` | Dead code behind `OPENSSL_VERSION_NUMBER < 0x10100000L`; macro still exists | Delete the pre-1.1.0 branch |
| `src/communication/context.cpp:49`, `src/communication/cluster_tls.cpp:54` | `SSL_OP_NO_SSLv2`, `SSL_OP_NO_SSLv3` | Still defined; `SSL_OP_NO_SSLv2` is `0x0`, SSLv3 support is removed at runtime | Optional: drop, rely on `SSL_CTX_set_min_proto_version` |
| `src/auth/crypto.cpp:197-220` | `SHA256_Init`/`Update`/`Final`, `SHA256_CTX` | Dead code behind `OPENSSL_VERSION_MAJOR >= 3` else-branch; still declared, deprecated since 3.0 | Delete the OpenSSL 1.1 branch |
| `src/auth/crypto.cpp:330` | `PKCS5_PBKDF2_HMAC` | Unchanged API; new lower-bound enforcement in a 4.0-built FIPS provider | No code change; see behaviour note |
| `src/communication/client.cpp`, `session.hpp`, `coordinator_cert_reloader.cpp` | `ERR_clear_error()` before TLS I/O | Still valid; no longer needed for `SSL_get_error()` | Optional cleanup |
| Everything else (`SSL_*`, `X509_STORE_*`, `PEM_read_*`, `EVP_MD_fetch`, `EVP_Digest*`, `OSSL_PROVIDER_*`, `OSSL_PARAM_*`, `RAND_bytes_ex`, `BIO_new_socket`, `CRYPTO_memcmp`) | Current 3.x API | Present and unchanged in 4.0 | None |

## Required changes

Strictly, none: every symbol resolves in 4.0 with the default
`OPENSSL_API_COMPAT` (no deprecation level set). The two items below are the
ones that stop being true if the build ever defines `OPENSSL_NO_DEPRECATED_1_1_0`
or `OPENSSL_API_COMPAT=0x10100000L`, which is the direction the 4.0 migration
guide pushes.

### 1. Library initialisation (`src/communication/init.cpp:153-162`)

```cpp
SSLInit::SSLInit() {
  SSL_library_init();
  OpenSSL_add_ssl_algorithms();
  SSL_load_error_strings();
  ERR_load_crypto_strings();
  ...
  SetupThreading();
}
```

In 4.0 these four are macros that expand to `OPENSSL_init_ssl(0, NULL)` and
`OPENSSL_init_ssl(OPENSSL_INIT_LOAD_SSL_STRINGS | OPENSSL_INIT_LOAD_CRYPTO_STRINGS, NULL)`
and are only defined when `OPENSSL_NO_DEPRECATED_1_1_0` is not set
(`include/openssl/ssl.h`, `include/openssl/err.h`). Since 1.1.0 the library
initialises itself on first use, so the whole block can become either nothing
or a single explicit call:

```cpp
OPENSSL_init_ssl(OPENSSL_INIT_LOAD_SSL_STRINGS | OPENSSL_INIT_LOAD_CRYPTO_STRINGS, nullptr);
```

Docs: [OPENSSL_init_ssl(3)](https://docs.openssl.org/4.0/man3/OPENSSL_init_ssl/),
[OPENSSL_init_crypto(3)](https://docs.openssl.org/4.0/man3/OPENSSL_init_crypto/).

### 2. Pre-1.1.0 thread locking (`src/communication/init.cpp:43-70`)

`SetupThreading()` / `Cleanup()` install `CRYPTO_set_locking_callback` and
`CRYPTO_set_id_callback` under `#if OPENSSL_VERSION_NUMBER < 0x10100000L`.
That branch has not compiled since the 1.1.0 move and 4.0 keeps the macros
only as no-ops behind the same deprecation guard (`include/openssl/crypto.h`).
Delete the branch and the empty stubs; OpenSSL has been thread-safe without
application locks since 1.1.0.

Docs: [CRYPTO_THREAD_run_once(3)](https://docs.openssl.org/4.0/man3/CRYPTO_THREAD_run_once/)
(the "Threads" section explains that the locking callbacks are gone).

## Recommended cleanups (compile either way)

### 3. `SSLv23_client_method` (`src/communication/context.cpp:40-44`)

The pre-1.1.0 branch uses `SSLv23_client_method()`. 4.0 removed the fixed
version methods (`SSLv3_*`, `TLSv1_*`, `TLSv1_1_*`, `TLSv1_2_*`) but kept
`SSLv23_*method` as plain aliases for `TLS_*method`, so this still compiles.
The live branch already uses `TLS_client_method()`; delete the `#if`.

Docs: [SSL_CTX_new(3)](https://docs.openssl.org/4.0/man3/SSL_CTX_new/).

### 4. `SSL_OP_NO_SSLv2` / `SSL_OP_NO_SSLv3` (`context.cpp:49`, `cluster_tls.cpp:54`, and the Asio `no_sslv2`/`no_sslv3` options)

Both macros remain defined in 4.0 (`SSL_OP_NO_SSLv2` is `0x0`, as it has been
since 1.1.0). SSLv3 itself is removed from the library, so the options are
inert. `ApplyTlsVersionPolicy()` already calls `SSL_CTX_set_min_proto_version`,
which is the supported way to express the floor; the options can go.

Docs: [SSL_CTX_set_options(3)](https://docs.openssl.org/4.0/man3/SSL_CTX_set_options/),
[SSL_CTX_set_min_proto_version(3)](https://docs.openssl.org/4.0/man3/SSL_CTX_set_min_proto_version/).

### 5. Low-level SHA-256 (`src/auth/crypto.cpp:197-220`)

`HashPasswordOpenSSL1_1` uses `SHA256_Init`/`SHA256_Update`/`SHA256_Final`.
These are still declared in 4.0 but marked `OSSL_DEPRECATEDIN_3_0`
(`include/openssl/sha.h`) and the function is only compiled when
`OPENSSL_VERSION_MAJOR < 3`, so it is dead on every supported build. The
`HashPasswordOpenSSL3` path with `EVP_MD_fetch` / `EVP_DigestInit_ex` is the
4.0-correct one. Delete the 1.1 branch and the `#if OPENSSL_VERSION_MAJOR >= 3`
selectors at lines 161, 227 and 232.

Docs: [SHA256_Init(3)](https://docs.openssl.org/4.0/man3/SHA256_Init/) (deprecation note),
[EVP_DigestInit(3)](https://docs.openssl.org/4.0/man3/EVP_DigestInit/).

### 6. `ERR_clear_error()` before TLS I/O

`client.cpp:89,151,208,301`, `session.hpp:173,289` and
`coordinator_cert_reloader.cpp:132` clear the error queue before `SSL_read`,
`SSL_write` and `SSL_connect` because `SSL_get_error()` used to inspect it.
In 4.0 `SSL_get_error()` no longer depends on the error stack, so these calls
are no longer required for correctness. They are harmless and still useful to
keep stale errors out of later `ERR_get_error()` reporting, so this is optional.

Docs: [SSL_get_error(3)](https://docs.openssl.org/4.0/man3/SSL_get_error/),
[ERR_clear_error(3)](https://docs.openssl.org/4.0/man3/ERR_clear_error/).

## Behavioural changes to be aware of

### 7. PBKDF2 lower bounds in a 4.0 FIPS provider (`src/auth/crypto.cpp:310-340`)

4.0's FIPS provider enforces minimum iteration count (1000), salt length (16
bytes), derived key length (112 bits) and password length (8 bytes) for
`PKCS5_PBKDF2_HMAC`, and the `pkcs5=1` flag that `PKCS5_PBKDF2_HMAC` sets no
longer bypasses the salt check (the comment at `crypto.cpp:311` describes the
3.x behaviour). Memgraph's constants satisfy the first three (`static_assert`s
at lines 302-304), but a password shorter than 8 bytes would fail to hash
under a 4.0 FIPS module. This only matters if a 4.0-built `fips.so` is ever
used; with the validated 3.1.2 provider loaded into a 4.0 libcrypto the
provider's own 3.1 rules apply and nothing changes. Source:
`providers/implementations/kdfs/pbkdf2.c` on the 4.0 branch.

Docs: [PKCS5_PBKDF2_HMAC(3)](https://docs.openssl.org/4.0/man3/PKCS5_PBKDF2_HMAC/),
[OSSL_PROVIDER-FIPS(7)](https://docs.openssl.org/4.0/man7/OSSL_PROVIDER-FIPS/).

### 8. No automatic cleanup at exit

4.0 no longer frees global state via `atexit()`; `OPENSSL_cleanup()` is a
no-op unless destructor support is available. Memgraph does not call
`OPENSSL_cleanup()` or `OPENSSL_atexit()` (the latter is removed), so the
only visible effect is that leak checkers may report reachable OpenSSL
allocations at exit.

Docs: [OPENSSL_cleanup(3)](https://docs.openssl.org/4.0/man3/OPENSSL_cleanup/).

### 9. Version macros

`OPENSSL_VERSION_NUMBER` becomes `0x40000000L` and `OPENSSL_VERSION_MAJOR`
becomes `4`. All existing guards in `src/` are of the form
`< 0x10100000L` or `>= 3`, so they select the modern branch as intended.
`SSLInit`'s FIPS code (`init.cpp:70-150`) reads provider name and version via
`OSSL_PROVIDER_get_params`, which is unchanged.

Docs: [OpenSSL_version(3)](https://docs.openssl.org/4.0/man3/OpenSSL_version/).

## Boost.Asio SSL headers (included by `src/communication/*`)

Boost 1.91 (`boost/asio/ssl/impl/context.ipp`,
`boost/asio/ssl/detail/impl/openssl_init.ipp`) still references
`SSLv2_*method`, `SSLv23_*method`, `SSL_library_init`, `CRYPTO_set_locking_callback`,
`ERR_remove_state` and `ERR_remove_thread_state`, all of which are removed or
deprecated in 4.0, but every reference is inside
`#if OPENSSL_VERSION_NUMBER < 0x10100000L` (or older) guards. The branches
compiled for 4.0 use `TLS_method()` plus `SSL_CTX_set_min_proto_version`.
The context methods Memgraph selects (`tls_client`, `tls_server`) and options
(`default_workarounds`, `no_sslv2`, `no_sslv3`, `single_dh_use`) all map to
4.0-present APIs. No change needed.

## Not covered here

- Conan packages that link OpenSSL (`mgclient`, `nuraft`, `pulsar-client-cpp`,
  `aws-sdk-cpp`, `libcurl`, `librdkafka`, ...) each need their own check and a
  recipe that builds against 4.0; `conanfile.py` pins one OpenSSL across the
  graph with `override=True`.
- The embedded Python's `ssl`, `hashlib` and the `cryptography` / `xmlsec`
  wheels bundle or link their own OpenSSL and are unaffected by what Memgraph
  links.
- 4.0 is not an LTS release (support ends 14 May 2027).
