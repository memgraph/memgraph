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

import mgp


@mgp.read_proc(required_privileges=["READ_FILE"])
def declared() -> mgp.Record(ok=bool):
    return mgp.Record(ok=True)


@mgp.read_proc
def checked(ctx: mgp.ProcCtx, path: str = "") -> mgp.Record(ok=bool):
    if path:
        ctx.check_privilege("READ_FILE")
    return mgp.Record(ok=True)


@mgp.function
def checked_function(ctx: mgp.FuncCtx, path: str = ""):
    if path:
        ctx.check_privilege("READ_FILE")
    return True
