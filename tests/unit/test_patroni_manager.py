# Copyright 2021 Canonical Ltd.
# See LICENSE file for licensing details.
import os
import time
from contextlib import contextmanager
from unittest.mock import MagicMock, Mock, PropertyMock, call, mock_open, patch, sentinel

import pytest
import requests
from charmlibs import snap
from single_kernel_postgresql.config.enums import Substrates
from single_kernel_postgresql.config.exceptions import (
    SwitchoverFailedError,
    SwitchoverNotSyncError,
)
from single_kernel_postgresql.config.literals import API_REQUEST_TIMEOUT
from single_kernel_postgresql.core.state import CharmState
from single_kernel_postgresql.managers.patroni import PatroniManager
from single_kernel_postgresql.workload.k8s import K8sWorkload
from single_kernel_postgresql.workload.vm import VMWorkload
from tenacity import Future, RetryError, stop_after_delay, wait_fixed

PATRONI_SERVICE = "patroni"


# This method will be used by the mock to replace requests.get
def mocked_requests_get(*args, **kwargs):
    class MockResponse:
        def __init__(self, json_data):
            self.json_data = json_data

        def json(self):
            return self.json_data

        elapsed = Mock()

    data = {
        "http://server1/cluster": {
            "members": [{"name": "postgresql-0", "host": "1.1.1.1", "role": "leader", "lag": "1"}]
        },
        "http://server1/health": {"state": "running"},
        "http://server4/cluster": {"members": []},
    }
    if args[0] in data:
        return MockResponse(data[args[0]])

    raise requests.exceptions.Timeout()


@pytest.fixture(autouse=True)
def patroni(substrate):
    mock_charm = Mock()
    mock_container = Mock()
    workload = VMWorkload(".") if substrate == Substrates.VM else K8sWorkload(".", mock_container)
    with patch(
        "single_kernel_postgresql.workload.base.BaseWorkload.get_postgresql_version",
        return_value="16.6",
    ):
        patroni = PatroniManager(
            state=CharmState(charm=mock_charm, substrate=substrate, s3_requirer=Mock()),
            workload=workload,
        )
    yield patroni


def test_get_member_ip(patroni):
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.parallel_patroni_get_request",
            return_value=None,
        ) as _parallel_patroni_get_request,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.endpoints",
            new_callable=PropertyMock,
            return_value=["endpoint1", "endpoint2", "endpoint3"],
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.members_ips",
            new_callable=PropertyMock,
            return_value=["ip1", "ip2", "ip3"],
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
    ):
        # No IP if no members
        assert patroni.get_member_ip("test") is None

        _parallel_patroni_get_request.return_value = {
            "members": [
                {
                    "name": "postgresql-1",
                    "host": "2.2.2.2",
                },
                {
                    "name": "postgresql-0",
                    "host": "1.1.1.1",
                },
            ]
        }
        assert patroni.get_member_ip("postgresql-0") == "1.1.1.1"


def test_get_member_status(patroni):
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.parallel_patroni_get_request",
            return_value=None,
        ) as _parallel_patroni_get_request,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.endpoints",
            new_callable=PropertyMock,
            return_value=["endpoint1", "endpoint2", "endpoint3"],
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.members_ips",
            new_callable=PropertyMock,
            return_value=["ip1", "ip2", "ip3"],
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
    ):
        # An unreachable cluster (cluster_status raises RetryError) yields an empty
        # status instead of propagating the exception.
        assert patroni.get_member_status("postgresql-0") == ""

        _parallel_patroni_get_request.return_value = {
            "members": [
                {"name": "postgresql-1", "state": "running"},
                {"name": "postgresql-0", "state": "streaming"},
            ]
        }
        assert patroni.get_member_status("postgresql-0") == "streaming"


def test_get_patroni_health(patroni):
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch(
            "single_kernel_postgresql.managers.patroni.wait_fixed",
            return_value=wait_fixed(0),
        ),
        patch("requests.get", side_effect=mocked_requests_get) as _get,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.patroni_url",
            new_callable=PropertyMock,
        ) as _patroni_url,
    ):
        # Test when the Patroni API is reachable.
        _patroni_url.return_value = "http://server1"
        health = patroni.get_patroni_health()

        assert health == {"state": "running"}

        # Test when the Patroni API is not reachable.
        _patroni_url.return_value = "http://server2"
        with pytest.raises(RetryError):
            patroni.get_patroni_health()
            assert False


def test_get_primary(patroni):
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.parallel_patroni_get_request",
            return_value=None,
        ) as _parallel_patroni_get_request,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.endpoints",
            new_callable=PropertyMock,
            return_value=["endpoint1", "endpoint2", "endpoint3"],
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.members_ips",
            new_callable=PropertyMock,
            return_value=["ip1", "ip2", "ip3"],
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
    ):
        # No primary if no members
        assert patroni.get_primary() is None

        _parallel_patroni_get_request.return_value = {
            "members": [
                {
                    "name": "postgresql-1",
                    "role": "replica",
                },
                {
                    "name": "postgresql-0",
                    "role": "leader",
                },
            ]
        }
        # Test using the current Patroni URL.
        assert patroni.get_primary() == "postgresql-0"

        # Test requesting the primary in the unit name pattern.
        assert patroni.get_primary(unit_name_pattern=True) == "postgresql/0"


def test_is_creating_backup(patroni):
    with patch(
        "single_kernel_postgresql.managers.patroni.PatroniManager.cluster_status"
    ) as _cluster_status:
        # Test when one member is creating a backup.
        _cluster_status.return_value = [
            {"name": "postgresql-0"},
            {"name": "postgresql-1", "tags": {"is_creating_backup": True}},
        ]
        assert patroni.is_creating_backup

        # Test when no member is creating a backup.
        del patroni.cached_cluster_status
        _cluster_status.return_value = [{"name": "postgresql-0"}, {"name": "postgresql-1"}]
        assert not patroni.is_creating_backup


def test_is_replication_healthy(patroni):
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch(
            "single_kernel_postgresql.managers.patroni.wait_fixed",
            return_value=wait_fixed(0),
        ),
        patch("requests.get") as _get,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.get_primary"
        ) as _get_primary,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.get_standby_leader"
        ) as _get_standby_leader,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.endpoints",
            new_callable=PropertyMock,
            return_value=["endpoint1", "endpoint2", "endpoint3"],
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.members_ips",
            new_callable=PropertyMock,
            return_value=["ip1", "ip2", "ip3"],
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
    ):
        # Test when replication is healthy.
        _get.return_value.status_code = 200
        assert patroni.is_replication_healthy()

        # Test when replication is not healthy.
        _get.side_effect = [
            MagicMock(status_code=200),
            MagicMock(status_code=200),
            MagicMock(status_code=503),
        ]
        assert not patroni.is_replication_healthy()

        # Test no primary
        _get.side_effect = None
        _get.return_value.status_code = 200
        _get_primary.return_value = None
        _get_standby_leader.return_value = None
        assert not patroni.is_replication_healthy()

        # Standby leader
        _get_standby_leader.return_value = "standby"
        assert patroni.is_replication_healthy()


def test_is_member_isolated(patroni):
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch(
            "single_kernel_postgresql.managers.patroni.wait_fixed",
            return_value=wait_fixed(0),
        ),
        patch("requests.get", side_effect=mocked_requests_get) as _get,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.get_primary"
        ) as _get_primary,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.patroni_url",
            new_callable=PropertyMock,
        ) as _patroni_url,
    ):
        # Test when it wasn't possible to connect to the Patroni API.
        _patroni_url.return_value = "http://server3"
        assert not patroni.is_member_isolated

        # Test when the member isn't isolated from the cluster.
        _patroni_url.return_value = "http://server1"
        assert not patroni.is_member_isolated

        # Test when the member is isolated from the cluster.
        _patroni_url.return_value = "http://server4"
        assert patroni.is_member_isolated


def test_start_patroni(substrate, patroni):
    if substrate == Substrates.K8S:
        pytest.skip("VM only")
        return

    with (
        patch(
            "single_kernel_postgresql.workload.vm.snap.start",
            side_effect=[None, snap.Error("failed")],
        ) as start,
        patch(
            "single_kernel_postgresql.workload.vm.service_states", return_value={"patroni": True}
        ),
    ):
        assert patroni.start_patroni()
        start.assert_called_once_with(
            "charmed-postgresql", services=[PATRONI_SERVICE], enable=True
        )
        assert not patroni.start_patroni()


@pytest.mark.parametrize(
    "states,expected", [({"patroni": False}, True), ({"patroni": True}, False), ({}, False)]
)
def test_stop_patroni(substrate, patroni, states, expected):
    if substrate == Substrates.K8S:
        pytest.skip("VM only")
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.charm_refresh.snap_name",
            return_value="custom-postgresql",
        ) as snap_name,
        patch("single_kernel_postgresql.managers.patroni.snap.stop") as stop,
        patch(
            "single_kernel_postgresql.managers.patroni.service_states", return_value=states
        ) as query,
    ):
        assert patroni.stop_patroni() is expected
        stop.assert_called_once_with("custom-postgresql", services=[PATRONI_SERVICE], disable=True)
        query.assert_called_once_with("custom-postgresql")
        snap_name.assert_called_once_with()


def test_stop_patroni_handles_errors(substrate, patroni):
    if substrate == Substrates.K8S:
        pytest.skip("VM only")
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.snap.stop",
            side_effect=snap.Error("failed"),
        ) as stop,
        patch("single_kernel_postgresql.managers.patroni.service_states") as query,
    ):
        assert not patroni.stop_patroni()
        query.assert_not_called()
        stop.side_effect = None
        query.side_effect = snap.ConnectionError("failed query")
        assert not patroni.stop_patroni()
        query.assert_called_once_with("charmed-postgresql")


def test_switchover(patroni):
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch("requests.post") as _post,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.get_primary"
        ) as _get_primary,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.cluster_status",
            side_effect=RetryError(
                last_attempt=Future.construct(1, Exception("Unable to reach any units"), True)
            ),
        ),
    ):
        # Test a successful switchover.
        _get_primary.side_effect = ["postgresql-k8s-0", "postgresql-k8s-0", "postgresql-k8s-1"]
        response = _post.return_value
        response.status_code = 200
        patroni.switchover()
        _post.assert_called_once_with(
            "https://endpoint:8008/switchover",
            json={"leader": "postgresql-k8s-0"},
            verify=patroni.verify,
            auth=patroni._patroni_auth,
            timeout=API_REQUEST_TIMEOUT,
        )

        # Test a successful switchover with a candidate name.
        _post.reset_mock()
        _get_primary.side_effect = ["postgresql-k8s-0", "postgresql-k8s-0", "postgresql-k8s-2"]
        patroni.switchover("postgresql-k8s/2")
        _post.assert_called_once_with(
            "https://endpoint:8008/switchover",
            json={"leader": "postgresql-k8s-0", "candidate": "postgresql-k8s-2"},
            verify=patroni.verify,
            auth=patroni._patroni_auth,
            timeout=API_REQUEST_TIMEOUT,
        )

        # Test failed switchovers.
        _post.reset_mock()
        _get_primary.side_effect = ["postgresql-k8s-0", "postgresql-k8s-0", "postgresql-k8s-1"]
        with pytest.raises(SwitchoverFailedError):
            patroni.switchover("postgresql-k8s/2")
            assert False
        _post.assert_called_once_with(
            "https://endpoint:8008/switchover",
            json={"leader": "postgresql-k8s-0", "candidate": "postgresql-k8s-2"},
            verify=patroni.verify,
            auth=patroni._patroni_auth,
            timeout=API_REQUEST_TIMEOUT,
        )

        _post.reset_mock()
        _get_primary.side_effect = ["postgresql-k8s-0", "postgresql-k8s-0", "postgresql-k8s-2"]
        response.status_code = 400
        with pytest.raises(SwitchoverFailedError):
            patroni.switchover("postgresql-k8s/2")
            assert False
        _post.assert_called_once_with(
            "https://endpoint:8008/switchover",
            json={"leader": "postgresql-k8s-0", "candidate": "postgresql-k8s-2"},
            verify=patroni.verify,
            auth=patroni._patroni_auth,
            timeout=API_REQUEST_TIMEOUT,
        )

        # Test candidate, not sync
        _get_primary.side_effect = ["postgresql-k8s-0", "postgresql-k8s-0"]
        response = _post.return_value
        response.status_code = 412
        response.text = "candidate name does not match with sync_standby"
        with pytest.raises(SwitchoverNotSyncError):
            patroni.switchover("candidate")
            assert False


def test_update_synchronous_node_count(patroni):
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch("single_kernel_postgresql.managers.patroni.wait_fixed", return_value=wait_fixed(0)),
        patch("requests.patch") as _patch,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.synchronous_configuration",
            new_callable=PropertyMock,
            return_value=sentinel.synchronous_configuration,
        ),
    ):
        response = _patch.return_value
        response.status_code = 200

        patroni.update_synchronous_node_count()

        _patch.assert_called_once_with(
            "https://endpoint:8008/config",
            json=sentinel.synchronous_configuration,
            verify=patroni.verify,
            timeout=API_REQUEST_TIMEOUT,
            auth=patroni._patroni_auth,
        )

        # Test when the request fails.
        response.status_code = 500
        with pytest.raises(RetryError):
            patroni.update_synchronous_node_count()
            assert False


def test_set_max_timelines_history(patroni):
    with (
        patch("requests.patch") as _patch,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
    ):
        patroni.set_max_timelines_history()

        _patch.assert_called_once_with(
            "https://endpoint:8008/config",
            json={"max_timelines_history": 50},
            verify=patroni.verify,
            timeout=API_REQUEST_TIMEOUT,
            auth=patroni._patroni_auth,
        )


def test_configure_patroni_on_unit(substrate, patroni):
    if substrate == Substrates.K8S:
        pytest.skip("VM only")
        return

    with (
        patch("os.makedirs") as _makedirs,
        patch("os.chmod") as _chmod,
        patch("builtins.open") as _open,
        patch("os.chown") as _chown,
        patch("pwd.getpwnam") as _getpwnam,
        patch(
            "single_kernel_postgresql.workload.base.BaseWorkload.get_postgresql_version",
            return_value="16.6",
        ),
    ):
        _getpwnam.return_value.pw_uid = sentinel.uid
        _getpwnam.return_value.pw_gid = sentinel.gid

        patroni.configure_patroni_on_unit()

        assert _getpwnam.call_args_list == [call("_daemon_"), call("_daemon_")]
        _makedirs.assert_called_once_with(str(patroni.workload.paths.data), exist_ok=True)

        # Parent and data dir are both chowned (parent enables Patroni reinit rename/remove).
        _chown.assert_any_call(
            os.path.dirname(str(patroni.workload.paths.data)),
            uid=sentinel.uid,
            gid=sentinel.gid,
        )
        _chown.assert_any_call(
            str(patroni.workload.paths.data),
            uid=sentinel.uid,
            gid=sentinel.gid,
        )
        assert _chown.call_count == 2

        _open.assert_called_once_with(
            str(patroni.workload.paths.patroni_conf / "patroni.yaml"), "a"
        )
        _chmod.assert_called_once_with(str(patroni.workload.paths.data), 448)


def test_member_started_true(patroni):
    with (
        patch("requests.get") as _get,
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch("single_kernel_postgresql.managers.patroni.wait_fixed", return_value=wait_fixed(0)),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.workload.vm.VMWorkload.is_patroni_running", return_value=True
        ),
        patch(
            "single_kernel_postgresql.workload.k8s.K8sWorkload.is_patroni_running",
            return_value=True,
        ),
    ):
        _get.return_value.json.return_value = {"state": "running"}

        assert patroni.member_started

        _get.assert_called_once_with(
            "https://endpoint:8008/health",
            verify=patroni.verify,
            timeout=API_REQUEST_TIMEOUT,
            auth=patroni._patroni_auth,
        )


def test_member_started_false(patroni):
    with (
        patch("requests.get") as _get,
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch("single_kernel_postgresql.managers.patroni.wait_fixed", return_value=wait_fixed(0)),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.workload.vm.VMWorkload.is_patroni_running", return_value=True
        ),
        patch(
            "single_kernel_postgresql.workload.k8s.K8sWorkload.is_patroni_running",
            return_value=True,
        ),
    ):
        _get.return_value.json.return_value = {"state": "stopped"}

        assert not patroni.member_started

        _get.assert_called_once_with(
            "https://endpoint:8008/health",
            verify=patroni.verify,
            timeout=API_REQUEST_TIMEOUT,
            auth=patroni._patroni_auth,
        )


def test_member_started_error(patroni):
    with (
        patch("requests.get") as _get,
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch("single_kernel_postgresql.managers.patroni.wait_fixed", return_value=wait_fixed(0)),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.workload.vm.VMWorkload.is_patroni_running", return_value=True
        ),
        patch(
            "single_kernel_postgresql.workload.k8s.K8sWorkload.is_patroni_running",
            return_value=True,
        ),
    ):
        _get.side_effect = Exception

        assert not patroni.member_started

        _get.assert_called_once_with(
            "https://endpoint:8008/health",
            verify=patroni.verify,
            timeout=API_REQUEST_TIMEOUT,
            auth=patroni._patroni_auth,
        )


def test_member_inactive_true(patroni):
    with (
        patch("requests.get") as _get,
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch("single_kernel_postgresql.managers.patroni.wait_fixed", return_value=wait_fixed(0)),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.workload.vm.VMWorkload.is_patroni_running", return_value=True
        ),
        patch(
            "single_kernel_postgresql.workload.k8s.K8sWorkload.is_patroni_running",
            return_value=True,
        ),
    ):
        _get.return_value.json.return_value = {"state": "stopped"}

        assert patroni.member_inactive

        _get.assert_called_once_with(
            "https://endpoint:8008/health",
            verify=patroni.verify,
            timeout=API_REQUEST_TIMEOUT,
            auth=patroni._patroni_auth,
        )


def test_member_inactive_false(patroni):
    with (
        patch("requests.get") as _get,
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch("single_kernel_postgresql.managers.patroni.wait_fixed", return_value=wait_fixed(0)),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.workload.vm.VMWorkload.is_patroni_running", return_value=True
        ),
        patch(
            "single_kernel_postgresql.workload.k8s.K8sWorkload.is_patroni_running",
            return_value=True,
        ),
    ):
        _get.return_value.json.return_value = {"state": "starting"}

        assert not patroni.member_inactive

        _get.assert_called_once_with(
            "https://endpoint:8008/health",
            verify=patroni.verify,
            timeout=API_REQUEST_TIMEOUT,
            auth=patroni._patroni_auth,
        )


def test_member_inactive_error(patroni):
    with (
        patch("requests.get") as _get,
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch("single_kernel_postgresql.managers.patroni.wait_fixed", return_value=wait_fixed(0)),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.workload.vm.VMWorkload.is_patroni_running", return_value=True
        ),
        patch(
            "single_kernel_postgresql.workload.k8s.K8sWorkload.is_patroni_running",
            return_value=True,
        ),
    ):
        _get.side_effect = Exception

        assert patroni.member_inactive

        _get.assert_called_once_with(
            "https://endpoint:8008/health",
            verify=patroni.verify,
            timeout=API_REQUEST_TIMEOUT,
            auth=patroni._patroni_auth,
        )


def test_member_inactive_patroni_not_running(patroni):
    with (
        patch("requests.get") as _get,
        patch(
            "single_kernel_postgresql.workload.vm.VMWorkload.is_patroni_running",
            return_value=False,
        ),
        patch(
            "single_kernel_postgresql.workload.k8s.K8sWorkload.is_patroni_running",
            return_value=False,
        ),
    ):
        # When the Patroni snap service is not running, the member is inactive
        # and we must not waste time querying the Patroni REST API.
        assert patroni.member_inactive

        _get.assert_not_called()


def test_patroni_logs(substrate, patroni):
    if substrate == Substrates.K8S:
        pytest.skip("VM only")
        return

    with patch(
        "single_kernel_postgresql.managers.patroni.logs_by_identifier", return_value="fake-logs"
    ) as logs:
        assert patroni.patroni_logs() == "fake-logs"
        assert patroni.patroni_logs("all") == "fake-logs"
        assert patroni.patroni_logs(2) == "fake-logs"
        assert logs.call_args_list == [
            call("charmed-postgresql", "charmed-postgresql.patroni", limit=10),
            call("charmed-postgresql", "charmed-postgresql.patroni", limit=None),
            call("charmed-postgresql", "charmed-postgresql.patroni", limit=2),
        ]
        logs.side_effect = snap.Error("failed")
        assert patroni.patroni_logs() == ""


def test_last_postgresql_logs(substrate, patroni):
    if substrate == Substrates.K8S:
        pytest.skip("VM only")
        return

    with (
        patch("glob.glob") as _glob,
        patch("builtins.open", mock_open(read_data="fake-logs")) as _open,
        patch(
            "single_kernel_postgresql.workload.base.BaseWorkload.get_postgresql_version",
            return_value="16.6",
        ),
    ):
        # Test when there are no files to read.
        assert patroni.last_postgresql_logs() == ""
        _open.assert_not_called()

        # Test when there are multiple files in the logs directory.
        _glob.return_value = [
            "/var/snap/charmed-postgresql/common/var/log/postgresql/postgresql.log.1",
            "/var/snap/charmed-postgresql/common/var/log/postgresql/postgresql.log.2",
            "/var/snap/charmed-postgresql/common/var/log/postgresql/postgresql.log.3",
        ]
        assert patroni.last_postgresql_logs() == "fake-logs"
        _open.assert_called_once_with(
            "/var/snap/charmed-postgresql/common/var/log/postgresql/postgresql.log.3"
        )

        # Test when the charm fails to read the logs.
        _open.reset_mock()
        _open.side_effect = OSError
        assert patroni.last_postgresql_logs() == ""
        _open.assert_called_with(
            "/var/snap/charmed-postgresql/common/var/log/postgresql/postgresql.log.3"
        )


def test_get_patroni_restart_condition(substrate, patroni):
    if substrate == Substrates.K8S:
        pytest.skip("VM only")
        return

    mock = mock_open()
    with patch("builtins.open", mock) as _open:
        # Test when there is a restart condition set.
        _open.return_value.__enter__.return_value.read.return_value = "Restart=always"
        assert patroni.get_patroni_restart_condition() == "always"

        # Test when there is no restart condition set.
        _open.return_value.__enter__.return_value.read.return_value = ""
        with pytest.raises(RuntimeError):
            patroni.get_patroni_restart_condition()
            assert False


@pytest.mark.parametrize("new_restart_condition", ["on-success", "on-failure"])
def test_update_patroni_restart_condition(substrate, patroni, new_restart_condition):
    if substrate == Substrates.K8S:
        pytest.skip("VM only")
        return

    with (
        patch("builtins.open", mock_open(read_data="Restart=always")) as _open,
        patch("single_kernel_postgresql.managers.patroni.daemon_reload") as _daemon_reload,
    ):
        _open.return_value.__enter__.return_value.read.return_value = "Restart=always"
        patroni.update_patroni_restart_condition(new_restart_condition)
        _open.return_value.__enter__.return_value.write.assert_called_once_with(
            f"Restart={new_restart_condition}"
        )
        _daemon_reload.assert_called_once_with()


def test_are_replicas_up(patroni):
    with patch(
        "single_kernel_postgresql.managers.patroni.PatroniManager.cluster_status"
    ) as _cluster_status:
        _cluster_status.return_value = [
            {"host": "1.1.1.1", "state": "running"},
            {"host": "2.2.2.2", "state": "streaming"},
            {"host": "3.3.3.3", "state": "other state"},
        ]
        assert patroni.are_replicas_up() == {"1.1.1.1": True, "2.2.2.2": True, "3.3.3.3": False}

        # Return None on error
        del patroni.cached_cluster_status
        _cluster_status.side_effect = Exception
        assert patroni.are_replicas_up() is None


def test_primary_endpoint_ready(substrate, patroni):
    if substrate == Substrates.VM:
        pytest.skip("K8s only")
        return
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch(
            "single_kernel_postgresql.managers.patroni.wait_fixed",
            return_value=wait_fixed(0),
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.primary_endpoint",
            new_callable=PropertyMock,
            return_value=None,
        ) as _primary_endpoint,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch("requests.get") as _get,
    ):
        # No primary
        assert not patroni.primary_endpoint_ready

        # Test with an issue when trying to connect to the Patroni API.
        _primary_endpoint.return_value = "endpoint"
        _get.side_effect = RetryError
        assert not patroni.primary_endpoint_ready

        # Mock the request return values.
        _get.side_effect = None
        _get.return_value.json.return_value = {"state": "stopped"}

        # Test with the primary endpoint not ready yet.
        assert not patroni.primary_endpoint_ready

        # Test with the primary endpoint ready.
        _get.return_value.json.return_value = {"state": "running"}
        assert patroni.primary_endpoint_ready


def test_primary_endpoint_ready_brackets_ipv6(substrate, patroni):
    if substrate == Substrates.VM:
        pytest.skip("K8s only")
        return
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch(
            "single_kernel_postgresql.managers.patroni.wait_fixed",
            return_value=wait_fixed(0),
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.primary_endpoint",
            new_callable=PropertyMock,
            return_value="fd42:a615:ea50:2a68:216:3eff:fef1:6b2",
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch("requests.get") as _get,
    ):
        _get.return_value.json.return_value = {"state": "running"}

        assert patroni.primary_endpoint_ready

        _get.assert_called_once_with(
            "https://[fd42:a615:ea50:2a68:216:3eff:fef1:6b2]:8008/health",
            verify=patroni.verify,
            auth=patroni._patroni_auth,
            timeout=API_REQUEST_TIMEOUT,
        )


def test_primary_endpoint_ready_fails_fast_on_connection_error(substrate, patroni):
    """The first connection-level error returns False without burning the retry budget.

    The leader's re-emitted pebble-ready calls this on every hook; a 10s retry
    budget per hook starved the peer-relation cascade (test_symlinks, CI
    2026-10-15). The pebble-ready defer supplies the retry cadence instead.
    """
    if substrate == Substrates.VM:
        pytest.skip("K8s only")
        return
    started = time.monotonic()
    with (
        patch(
            "single_kernel_postgresql.core.state.CharmState.primary_endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch("requests.get") as _get,
    ):
        _get.side_effect = requests.exceptions.ConnectionError("connection refused")
        assert not patroni.primary_endpoint_ready
        assert _get.call_count == 1
        assert time.monotonic() - started < 2


def test_primary_endpoint_ready_still_retries_endpoint_not_ready(substrate, patroni):
    """EndpointNotReady (non-running state) is still retried within the budget."""
    if substrate == Substrates.VM:
        pytest.skip("K8s only")
        return
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0.5),
        ),
        patch(
            "single_kernel_postgresql.managers.patroni.wait_fixed",
            return_value=wait_fixed(0.05),
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.primary_endpoint",
            new_callable=PropertyMock,
            return_value="endpoint",
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch("requests.get") as _get,
    ):
        _get.return_value.json.return_value = {"state": "stopped"}
        assert not patroni.primary_endpoint_ready
        assert _get.call_count >= 2


@contextmanager
def _switchover_patches(endpoint="endpoint"):
    """Common patches for the switchover target-selection tests."""
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.stop_after_delay",
            return_value=stop_after_delay(0),
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value=endpoint,
        ),
    ):
        yield


def test_switchover_posts_to_leader_api_url_when_local_unreachable(patroni):
    with (
        _switchover_patches("postgresql-k8s-2.postgresql-k8s-endpoints"),
        patch("requests.post") as _post,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.get_primary"
        ) as _get_primary,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.cluster_status"
        ) as _cluster_status,
    ):
        _get_primary.side_effect = ["postgresql-k8s-0", "postgresql-k8s-0", "postgresql-k8s-1"]
        _cluster_status.return_value = [
            {
                "name": "postgresql-k8s-0",
                "role": "leader",
                "state": "running",
                "api_url": "https://postgresql-k8s-0.postgresql-k8s-endpoints:8008",
            },
            {
                "name": "postgresql-k8s-2",
                "role": "replica",
                "state": "running",
                "api_url": "https://postgresql-k8s-2.postgresql-k8s-endpoints:8008",
            },
        ]
        _post.side_effect = [
            requests.exceptions.ConnectionError("connection refused"),
            MagicMock(status_code=200),
        ]

        # The local unit (postgresql-k8s-2) is down; the leader's API URL is tried first
        # and, after a ConnectionError, the next running member serves the request.
        patroni.switchover(candidate="postgresql-k8s/1")

        assert _post.call_count == 2
        assert (
            _post.call_args_list[0].args[0]
            == "https://postgresql-k8s-0.postgresql-k8s-endpoints:8008/switchover"
        )
        assert _post.call_args_list[0].kwargs == {
            "json": {"leader": "postgresql-k8s-0", "candidate": "postgresql-k8s-1"},
            "verify": patroni.verify,
            "auth": patroni._patroni_auth,
            "timeout": API_REQUEST_TIMEOUT,
        }
        assert (
            _post.call_args_list[1].args[0]
            == "https://postgresql-k8s-2.postgresql-k8s-endpoints:8008/switchover"
        )


def test_switchover_falls_back_to_local_when_cluster_status_unreachable(patroni):
    with (
        _switchover_patches(),
        patch("requests.post") as _post,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.get_primary"
        ) as _get_primary,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.cluster_status"
        ) as _cluster_status,
    ):
        _get_primary.side_effect = ["postgresql-k8s-0", "postgresql-k8s-0", "postgresql-k8s-1"]
        _cluster_status.side_effect = RetryError(
            last_attempt=Future.construct(1, Exception("Unable to reach any units"), True)
        )
        response = _post.return_value
        response.status_code = 200

        patroni.switchover()

        _post.assert_called_once_with(
            "https://endpoint:8008/switchover",
            json={"leader": "postgresql-k8s-0"},
            verify=patroni.verify,
            auth=patroni._patroni_auth,
            timeout=API_REQUEST_TIMEOUT,
        )


def test_switchover_hops_within_attempt_and_retries_when_all_targets_down(patroni):
    with (
        _switchover_patches(),
        patch("requests.post") as _post,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.get_primary"
        ) as _get_primary,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.cluster_status"
        ) as _cluster_status,
    ):
        _get_primary.return_value = "postgresql-k8s-0"
        _cluster_status.return_value = [
            {
                "name": "postgresql-k8s-0",
                "role": "leader",
                "state": "running",
                "api_url": "https://postgresql-k8s-0.postgresql-k8s-endpoints:8008",
            },
            {
                "name": "postgresql-k8s-2",
                "role": "replica",
                "state": "running",
                "api_url": "https://postgresql-k8s-2.postgresql-k8s-endpoints:8008",
            },
        ]
        _post.side_effect = requests.exceptions.ConnectionError("connection refused")

        with pytest.raises(RetryError):
            patroni.switchover(candidate="postgresql-k8s/1")

        # One POST per configured endpoint (leader, other running member, local fallback)
        # before the attempt re-raises and tenacity gives up (stop_after_delay(0)).
        assert _post.call_count == 3
        assert [c.args[0] for c in _post.call_args_list] == [
            "https://postgresql-k8s-0.postgresql-k8s-endpoints:8008/switchover",
            "https://postgresql-k8s-2.postgresql-k8s-endpoints:8008/switchover",
            "https://endpoint:8008/switchover",
        ]


def test_switchover_uses_standby_leader_api_url_on_async_cluster(patroni):
    with (
        _switchover_patches(),
        patch("requests.post") as _post,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.get_standby_leader"
        ) as _get_standby_leader,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.cluster_status"
        ) as _cluster_status,
    ):
        _get_standby_leader.side_effect = ["db2-0", "db2-0", "db2-1"]
        _cluster_status.return_value = [
            {
                "name": "db2-0",
                "role": "standby_leader",
                "state": "running",
                "api_url": "https://db2-0.db2-endpoints:8008",
            },
            {
                "name": "db2-1",
                "role": "replica",
                "state": "running",
                "api_url": "https://db2-1.db2-endpoints:8008",
            },
        ]
        _post.side_effect = [MagicMock(status_code=200)]

        patroni.switchover(candidate="db2/1", async_cluster=True)

        assert _post.call_count == 1
        assert _post.call_args.args[0] == "https://db2-0.db2-endpoints:8008/switchover"
        assert _post.call_args.kwargs["json"] == {
            "leader": "db2-0",
            "candidate": "db2-1",
        }


def test_switchover_http_response_does_not_hop(patroni):
    with (
        _switchover_patches("postgresql-k8s-2.postgresql-k8s-endpoints"),
        patch("requests.post") as _post,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.get_primary"
        ) as _get_primary,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.cluster_status"
        ) as _cluster_status,
    ):
        _get_primary.return_value = "postgresql-k8s-0"
        _cluster_status.return_value = [
            {
                "name": "postgresql-k8s-0",
                "role": "leader",
                "state": "running",
                "api_url": "https://postgresql-k8s-0.postgresql-k8s-endpoints:8008",
            },
            {
                "name": "postgresql-k8s-1",
                "role": "replica",
                "state": "running",
                "api_url": "https://postgresql-k8s-1.postgresql-k8s-endpoints:8008",
            },
        ]
        _post.return_value = MagicMock(
            status_code=412, text="candidate name does not match with sync_standby"
        )

        with pytest.raises(SwitchoverNotSyncError):
            patroni.switchover(candidate="postgresql-k8s/1")

        # Any HTTP response (even an error status) finishes the attempt: no member hop.
        assert _post.call_count == 1
        assert (
            _post.call_args.args[0]
            == "https://postgresql-k8s-0.postgresql-k8s-endpoints:8008/switchover"
        )


def test_switchover_fails_fast_when_primary_unresolvable(patroni):
    """A leader-less switchover is never POSTed: fail fast with SwitchoverFailedError."""
    with (
        _switchover_patches(),
        patch("requests.post") as _post,
        patch(
            "single_kernel_postgresql.managers.patroni.PatroniManager.cluster_status"
        ) as _cluster_status,
    ):
        _cluster_status.side_effect = RetryError(
            last_attempt=Future.construct(1, Exception("Unable to reach any units"), True)
        )

        with pytest.raises(SwitchoverFailedError):
            patroni.switchover()

        # No leader-less body is ever sent to Patroni.
        _post.assert_not_called()


# -- cluster_status hook-local memoization -------------------------------------


_CLUSTER_MEMBERS = [
    {"name": "postgresql-0", "host": "10.1.1.1", "role": "leader", "state": "running"},
    {"name": "postgresql-1", "host": "10.1.1.2", "role": "replica", "state": "streaming"},
]


@contextmanager
def _cluster_api_patches(members=_CLUSTER_MEMBERS):
    """Common patches so cluster_status reaches the (mocked) upstream fetch."""
    with (
        patch(
            "single_kernel_postgresql.managers.patroni.parallel_patroni_get_request",
            return_value={"members": members},
        ) as _parallel,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.endpoints",
            new_callable=PropertyMock,
            return_value=["10.1.1.2"],
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.members_ips",
            new_callable=PropertyMock,
            return_value=["10.1.1.1", "10.1.1.2"],
        ),
        patch(
            "single_kernel_postgresql.core.state.CharmState.endpoint",
            new_callable=PropertyMock,
            return_value="10.1.1.1",
        ),
    ):
        yield _parallel


def test_cluster_status_burst_shares_one_upstream_fetch(patroni):
    """Back-to-back membership/role reads within the TTL fetch /cluster exactly once.

    The collect/reconcile bursts (role-status recompute, membership reconciliation)
    used to re-fetch the identical /cluster payload several times per hook
    (~7 fetches/hook measured in round5-test_charm.md).
    """
    with _cluster_api_patches() as _parallel:
        assert patroni.get_primary() == "postgresql-0"
        assert patroni.get_member_status("postgresql-1") == "streaming"
        assert patroni.get_member_ip("postgresql-0") == "10.1.1.1"
        assert patroni.get_running_cluster_members() == ["postgresql-0", "postgresql-1"]
        assert patroni.get_standby_leader() is None
        # K8s readiness is "all endpoints running" (only one endpoint patched here).
        assert patroni.are_all_members_ready() is (patroni.state.substrate == Substrates.VM)
        assert _parallel.call_count == 1


def test_cluster_status_mutations_invalidate_the_cache(patroni):
    """Service-control mutations drop the memo so post-mutation reads go upstream."""
    with _cluster_api_patches() as _parallel:
        assert patroni.get_primary() == "postgresql-0"
        assert _parallel.call_count == 1

        with (
            patch("single_kernel_postgresql.managers.patroni.snap.restart"),
            patch(
                "single_kernel_postgresql.managers.patroni.service_states",
                return_value={"patroni": True},
            ),
        ):
            assert patroni.restart_patroni() is True

        assert patroni.get_primary() == "postgresql-0"
        assert _parallel.call_count == 2


def test_cluster_status_alternative_endpoints_bypass_the_cache(patroni):
    """External-cluster reads (alternative_endpoints) are never served from the memo."""
    with _cluster_api_patches() as _parallel:
        assert patroni.get_primary(alternative_endpoints=["10.9.9.9"]) == "postgresql-0"
        assert patroni.get_primary(alternative_endpoints=["10.9.9.9"]) == "postgresql-0"
        # Two upstream rounds: the alternative (external-cluster) path is never memoized.
        assert _parallel.call_count == 2


def test_local_view_has_standby_leader(substrate, patroni):
    """The local /cluster read must never fall back to peers and must treat an.

    unreachable local API as 'present' (no raft reinit on uncertainty).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM only")

    def mocked_get(url, **kwargs):
        response = Mock()
        if "server5" in url:
            response.json.return_value = {
                "members": [
                    {"name": "db1-2", "role": "standby_leader", "state": "stopped"},
                    {"name": "db1-0", "role": "replica", "state": "streaming"},
                ]
            }
            return response
        if "server6" in url:
            response.json.return_value = {"members": [{"name": "db1-0", "role": "replica"}]}
            return response
        raise requests.exceptions.ConnectionError()

    with (
        patch("requests.get", side_effect=mocked_get),
        patch(
            "single_kernel_postgresql.core.state.CharmState.patroni_url",
            new_callable=PropertyMock,
        ) as _patroni_url,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
    ):
        _patroni_url.return_value = "https://server5"
        assert patroni.local_view_has_standby_leader() is True
        _patroni_url.return_value = "https://server6"
        assert patroni.local_view_has_standby_leader() is False
        _patroni_url.return_value = "https://server7"
        assert patroni.local_view_has_standby_leader() is True


def test_local_dcs_is_standby_cluster(substrate, patroni):
    """The local /config standby_cluster key separates a correct realm from a.

    divergent one; an unreachable local API must read as unknown (None).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM only")

    def mocked_get(url, **kwargs):
        response = Mock()
        if "server5" in url:
            response.json.return_value = {"standby_cluster": {"host": "10.1.1.1"}}
            return response
        if "server6" in url:
            response.json.return_value = {}
            return response
        raise requests.exceptions.ConnectionError()

    with (
        patch("requests.get", side_effect=mocked_get),
        patch(
            "single_kernel_postgresql.core.state.CharmState.patroni_url",
            new_callable=PropertyMock,
        ) as _patroni_url,
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.patroni_password",
            new_callable=PropertyMock,
            return_value="test-pass",
        ),
    ):
        _patroni_url.return_value = "https://server5"
        assert patroni.local_dcs_is_standby_cluster() is True
        _patroni_url.return_value = "https://server6"
        assert patroni.local_dcs_is_standby_cluster() is False
        _patroni_url.return_value = "https://server7"
        assert patroni.local_dcs_is_standby_cluster() is None
