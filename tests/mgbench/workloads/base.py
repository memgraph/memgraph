# Copyright 2023 Memgraph Ltd.
#
# Use of this software is governed by the Business Source License
# included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
# License, and you may not use this file except in compliance with the Business Source License.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0, included in the file
# licenses/APL.txt.

from abc import ABC

import helpers
from benchmark_context import BenchmarkContext
from constants import DatabaseLanguage, GraphVendors


# Base dataset class used as a template to create each individual dataset. All
# common logic is handled here.
class Workload(ABC):
    # Name of the workload/dataset.
    NAME = ""
    # List of all variants of the workload/dataset that exist.
    VARIANTS = ["default"]
    # One of the available variants that should be used as the default variant.
    DEFAULT_VARIANT = "default"

    # List of local files that should be used to import the dataset.
    LOCAL_FILE = None

    # URLs of remote dataset files that should be used to import the dataset, compressed in gz format.
    URL_FILE = None

    SQL_URL_FILE = None

    # URLs of remote durability snapshots of the dataset, per variant. A runner that can load one
    # imports the dataset from it instead of replaying URL_FILE's queries. Optional, and unrelated
    # to the query files: a variant without an entry here always takes the import-query path.
    URL_SNAPSHOT_FILE = None

    # Index files
    LOCAL_INDEX_FILE = None
    URL_INDEX_FILE = None

    # Number of vertices/edges for each variant.
    SIZES = {
        "default": {"vertices": 0, "edges": 0},
    }

    # Indicates whether the dataset has properties on edges.
    PROPERTIES_ON_EDGES = False

    def __init_subclass__(cls) -> None:
        name_prerequisite = "NAME" in cls.__dict__
        generator_prerequisite = "dataset_generator" in cls.__dict__
        generator_indexes_prerequisite = "indexes_generator" in cls.__dict__
        custom_import_prerequisite = "custom_import" in cls.__dict__
        basic_import_prerequisite = ("LOCAL_FILE" in cls.__dict__ or "URL_FILE" in cls.__dict__) and (
            "LOCAL_INDEX_FILE" in cls.__dict__ or "URL_INDEX_FILE" in cls.__dict__
        )

        if not name_prerequisite:
            raise ValueError(
                """
                Can't define a workload class {} without NAME property:  NAME = "dataset name"
                Name property defines the workload you want to execute, for example: "demo/*/*/*"
                """.format(
                    cls.__name__
                )
            )

        if generator_prerequisite and (custom_import_prerequisite or basic_import_prerequisite):
            raise ValueError(
                """
                The workload class {} cannot have defined dataset import and generate dataset at
                the same time.
                """.format(
                    cls.__name__
                )
            )

        if not generator_prerequisite and (not custom_import_prerequisite and not basic_import_prerequisite):
            raise ValueError(
                """
                The workload class {} need to have defined dataset import or dataset generator
                """.format(
                    cls.__name__
                )
            )

        if generator_prerequisite and not generator_indexes_prerequisite:
            raise ValueError("The workload class {} need to define indexes_generator for generating a dataset. ")

        return super().__init_subclass__()

    def __init__(self, variant: str = None, benchmark_context: BenchmarkContext = None):
        """
        Accepts a `variant` variable that indicates which variant
        of the dataset should be executed
        """
        self.benchmark_context = benchmark_context
        self._variant = variant
        self._vendor = benchmark_context.vendor_name
        self._file = None
        self._file_index = None
        self._snapshot_file = None
        self._url_snapshot = self.URL_SNAPSHOT_FILE.get(variant, None) if self.URL_SNAPSHOT_FILE else None

        if self.NAME == "":
            raise ValueError("Give your workload a name, by setting self.NAME")

        self._validate_variant_argument()
        self._validate_vendor_argument()

        self._set_local_files()
        self._set_url_files()

        self._set_local_index_file()
        self._set_url_index_file()

        self._size = self.SIZES[variant]
        if "vertices" in self._size or "edges" in self._size:
            self._num_vertices = self._size["vertices"]
            self._num_edges = self._size["edges"]

    def _validate_variant_argument(self) -> None:
        if self._variant is None:
            variant = self.DEFAULT_VARIANT

        if self._variant not in self.VARIANTS:
            raise ValueError("Invalid test variant!")

        if self._variant not in self.SIZES:
            raise ValueError("The variant doesn't have a defined dataset " "size!")

        if (self.LOCAL_FILE and self._variant not in self.LOCAL_FILE) and (
            self.URL_FILE and self._variant not in self.URL_FILE
        ):
            raise ValueError("The variant doesn't have a defined URL or LOCAL file path!")

    def _validate_vendor_argument(self) -> None:
        if (self.LOCAL_INDEX_FILE and self._vendor not in self.LOCAL_INDEX_FILE) and (
            self.URL_INDEX_FILE and self._vendor not in self.URL_INDEX_FILE
        ):
            raise ValueError("Vendor does not have INDEX for dataset!")

    def _set_local_files(self) -> None:
        if self.LOCAL_FILE is not None:
            self._local_file = self.LOCAL_FILE.get(self._variant, None)
        else:
            self._local_file = None

    def _set_url_files(self) -> None:
        url_file = (
            self.URL_FILE
            if GraphVendors.get_database_language(self._vendor) == DatabaseLanguage.CYPHER
            else self.SQL_URL_FILE
        )
        if url_file is not None:
            self._url_file = url_file.get(self._variant, None)
        else:
            self._url_file = None

    def _set_local_index_file(self) -> None:
        if self.LOCAL_INDEX_FILE is not None:
            self._local_index = self.LOCAL_INDEX_FILE.get(self._vendor, None)
        else:
            self._local_index = None

    def _set_url_index_file(self) -> None:
        if self.URL_INDEX_FILE is not None:
            for vendor, url in self.URL_INDEX_FILE.items():
                if vendor in self._vendor:
                    self._url_index = url
                    return

        self._url_index = None

    def _get_dataset_file_extension(self) -> str:
        match self.benchmark_context.vendor_name:
            case GraphVendors.MEMGRAPH | GraphVendors.NEO4J | GraphVendors.FALKORDB:
                return DatabaseLanguage.CYPHER
            case GraphVendors.POSTGRESQL:
                return DatabaseLanguage.SQL
            case _:
                raise Exception(f"Unknown vendor name {self.benchmark_context.vendor_name} for dataset file extension!")

    def prepare(self, directory):
        self._prepare_dataset_for_in_memory_workload(directory)

        if self._local_index is not None:
            print("Using local index file:", self._local_index)
            self._file_index = self._local_index
        elif self._url_index is not None:
            cached_index, exists = directory.get_file(self._vendor + f".{self._get_dataset_file_extension()}")
            if not exists:
                print("Downloading index file:", self._url_index)
                downloaded_file = helpers.download_file(self._url_index, directory.get_path())
                print("Unpacking and caching file:", downloaded_file)
                helpers.unpack_gz_and_move_file(downloaded_file, cached_index)
            print("Using cached index file:", cached_index)
            self._file_index = cached_index

    def _prepare_dataset_for_in_memory_workload(self, directory):
        if self._local_file is not None:
            print("Using local dataset file:", self._local_file)
            self._file = self._local_file
        elif self._url_file is not None:
            cached_input, exists = directory.get_file(f"dataset.{self._get_dataset_file_extension()}")
            if not exists:
                print("Downloading dataset file:", self._url_file)
                downloaded_file = helpers.download_file(self._url_file, directory.get_path())
                print("Unpacking and caching file:", downloaded_file)
                helpers.unpack_gz_and_move_file(downloaded_file, cached_input)
            print("Using cached dataset file:", cached_input)
            self._file = cached_input

    def get_variant(self):
        """Returns the current variant of the dataset."""
        return self._variant

    def get_index(self):
        """Get index file, defined by vendor"""
        return self._file_index

    def get_file(self):
        """
        Returns path to the file that contains dataset creation queries.
        """
        return self._file

    def get_size(self):
        """Returns number of vertices/edges for the current variant."""
        return self._size

    def get_snapshot_url(self):
        """Remote durability snapshot for the current variant, or None when it has none."""
        return self._url_snapshot

    def prepare_snapshot(self, directory):
        """
        Caches the variant's durability snapshot and returns its path. Kept apart from prepare(),
        because a run that loads a snapshot needs neither the dataset's import queries nor its index
        file, and downloading either of them would cost more than the load it replaces.
        """
        if self._url_snapshot is None:
            raise Exception("Workload {}/{} has no snapshot!".format(self.NAME, self._variant))
        cached_snapshot, exists = directory.get_file("snapshot")
        if not exists:
            print("Downloading snapshot file:", self._url_snapshot)
            downloaded_file = helpers.download_file(self._url_snapshot, directory.get_path())
            print("Unpacking and caching file:", downloaded_file)
            helpers.unpack_gz_and_move_file(downloaded_file, cached_snapshot)
        print("Using cached snapshot file:", cached_snapshot)
        self._snapshot_file = cached_snapshot
        return cached_snapshot

    def get_snapshot(self):
        """Path to the cached durability snapshot. None until prepare_snapshot has run."""
        return self._snapshot_file

    def custom_import(self, client) -> bool:
        print("Workload does not have a custom import")
        return False

    def dataset_generator(self) -> list:
        """
        Overridden by workloads that generate their dataset. Workloads that import one from a file or
        through custom_import inherit this, and an empty list is what routes them to the import path.
        """
        return []

    # All tests should be query generator functions that output all of the
    # queries that should be executed by the runner. The functions should be
    # named `benchmark__GROUPNAME__TESTNAME` and should not accept any
    # arguments.
