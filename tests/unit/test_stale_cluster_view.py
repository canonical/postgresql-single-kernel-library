# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.
"""A member cut off from the Raft majority makes the leader name a demoted primary.

postgresql-0 runs the hook. Its Patroni lost the Raft majority before a
switchover from postgresql-1 to postgresql-2, so it still answers /cluster
with the leader it last saw. Only postgresql-2 holds the leader lock, and
Patroni answers GET /primary with 200 on that member alone.

get_primary() names the host the charm publishes as `endpoints`. Only the
HTTP answers are faked; the request code runs as in a hook.
"""

from unittest.mock import Mock, PropertyMock, patch

import httpx
import pytest
from single_kernel_postgresql.config.enums import Substrates
from single_kernel_postgresql.core.state import CharmState
from single_kernel_postgresql.managers.patroni import PatroniManager
from single_kernel_postgresql.workload.vm import VMWorkload

HOSTS = {"postgresql-0": "10.0.0.1", "postgresql-1": "10.0.0.2", "postgresql-2": "10.0.0.3"}


def _cluster(leader: str) -> dict:
    return {
        "members": [
            {
                "name": name,
                "host": host,
                "role": "leader" if name == leader else "replica",
                "state": "running" if name == leader else "streaming",
            }
            for name, host in HOSTS.items()
        ]
    }


def _primary(name: str, holds_lock: bool) -> httpx.Response:
    # As Patroni answers: 200 on the lock holder only, and the body names the member.
    body = {"role": "master" if holds_lock else "replica", "patroni": {"name": name}}
    return httpx.Response(200 if holds_lock else 503, json=body)


PATRONI = {
    "10.0.0.1": {"/cluster": _cluster("postgresql-1"), "/primary": ("postgresql-0", False)},
    "10.0.0.2": {"/cluster": _cluster("postgresql-2"), "/primary": ("postgresql-1", False)},
    "10.0.0.3": {"/cluster": _cluster("postgresql-2"), "/primary": ("postgresql-2", True)},
}


def _patroni_api(request: httpx.Request) -> httpx.Response:
    answer = PATRONI[request.url.host][request.url.path]
    if request.url.path == "/primary":
        return _primary(*answer)
    return httpx.Response(200, json=answer)


def _client(**_kwargs) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(_patroni_api))


@pytest.mark.xfail(strict=True, reason="cluster_status() trusts the first /cluster answer")
def test_leader_cut_off_from_raft_names_the_member_holding_the_leader_lock():
    with patch(
        "single_kernel_postgresql.workload.base.BaseWorkload.get_postgresql_version",
        return_value="16.6",
    ):
        manager = PatroniManager(
            state=CharmState(charm=Mock(), substrate=Substrates.VM, s3_requirer=Mock()),
            workload=VMWorkload("."),
        )
    peer_app = "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication"
    with (
        patch(f"{peer_app}.patroni_password", new_callable=PropertyMock, return_value="pw"),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="10.0.0.1",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoints",
            new_callable=PropertyMock,
            return_value={"10.0.0.2", "10.0.0.3"},
        ),
        patch("single_kernel_postgresql.utils.AsyncClient", _client),
    ):
        assert manager.get_primary() == "postgresql-2"
