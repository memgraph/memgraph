add_library(mg-versioning STATIC)
add_library(mg::versioning ALIAS mg-versioning)
target_sources(mg-versioning
        PUBLIC
        FILE_SET HEADERS
        BASE_DIRS ..
        FILES
        branch_change_filter.hpp
        branch_create.hpp
        branch_engine.hpp
        branch_of.hpp
        branch_index_scan.hpp
        branch_info.hpp
        branch_listing.hpp
        branch_ledger.hpp
        branch_recovery.hpp
        branch_stats.hpp
        deleted_base_edges.hpp
        edge_overlay_index.hpp
        gate.hpp
        gid_table.hpp
        history_replay.hpp
        index_key_parts.hpp
        overlay_state.hpp
        overlay_index.hpp
        overlay_merge.hpp
        startup.hpp
        version_store.hpp

        PRIVATE
        branch_create.cpp
        branch_engine.cpp
        branch_index_scan.cpp
        branch_info.cpp
        branch_listing.cpp
        branch_ledger.cpp
        branch_recovery.cpp
        branch_stats.cpp
        gate.cpp
        history_replay.cpp
        startup.cpp
        version_store.cpp
)

target_link_libraries(mg-versioning PUBLIC mg-utils mg-kvstore mg-storage-v2 mg-metrics mg-memory-utils)
