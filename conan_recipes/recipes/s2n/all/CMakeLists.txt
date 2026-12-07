cmake_minimum_required(VERSION 3.15)
project(cmake_wrapper LANGUAGES C)

# We want to discover OpenSSL through CMakeDeps and use OpenSSL::Crypto target for linking
# https://github.com/aws/s2n-tls/blob/v1.3.31/CMakeLists.txt#L27-L28
# https://github.com/aws/s2n-tls/blob/v1.3.31/CMakeLists.txt#L379-L381
find_package(OpenSSL REQUIRED)

# s2n's libcrypto feature probes pass the crypto target to try_compile(), which does not
# carry over the targets it links to, so the include dir and libraries must be set on it directly.
find_library(S2N_CONAN_LIBCRYPTO NAMES crypto REQUIRED)
set(S2N_CONAN_LIBCRYPTO_DEPS "OpenSSL::Crypto")
if(TARGET ZLIB::ZLIB)
    # A static libcrypto built with zlib support does not link without it
    find_library(S2N_CONAN_ZLIB NAMES z zlib REQUIRED)
    list(APPEND S2N_CONAN_LIBCRYPTO_DEPS "${S2N_CONAN_ZLIB}")
endif()
add_library(crypto UNKNOWN IMPORTED)
set_target_properties(crypto PROPERTIES
    IMPORTED_LOCATION "${S2N_CONAN_LIBCRYPTO}"
    INTERFACE_INCLUDE_DIRECTORIES "${OpenSSL_INCLUDE_DIR}"
    INTERFACE_LINK_LIBRARIES "${S2N_CONAN_LIBCRYPTO_DEPS}")

add_subdirectory(src)
