# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.
"""Focused tests for the migrated VM lifecycle flows in the events handler.

Ports the load-bearing cases of the VM charm's tests (password ensure,
leader members bootstrap, update-status gates, teardown guards).
"""

from types import SimpleNamespace
from unittest.mock import Mock, PropertyMock, patch

import pytest
from charmlibs import snap
from ops import BlockedStatus, ModelError
from single_kernel_postgresql.config.enums import Substrates
from single_kernel_postgresql.config.literals import (
    EXTENSION_OBJECT_MESSAGE,
    EXTENSIONS_CHANGE_FAILED_MESSAGE,
    PEER_RELATION,
)
from single_kernel_postgresql.managers.patroni import PatroniManager
from single_kernel_postgresql.utils.backup import (
    FAILED_TO_CHECK_STANZA_ERROR_MESSAGE,
    S3_BLOCK_MESSAGES,
)


@pytest.fixture(autouse=True)
def _vm_only(substrate):
    if substrate != Substrates.VM:
        pytest.skip("the VM lifecycle flows are VM-only")


@pytest.fixture
def handler(harness):
    handler = harness.charm.postgresql_events_handler
    # Test doubles for the collaborators whose interactions these tests assert.
    handler.observer_manager = Mock()
    handler.backup_manager = Mock()
    handler.restore_manager = Mock()
    return handler


def _rel_id(harness):
    return harness.model.get_relation(PEER_RELATION).id


def test_on_leader_elected_ensures_missing_passwords(handler, harness):
    """Missing secrets are generated when the leader-elected flow runs."""
    handler.state.config = Mock()
    handler.state.config.system_users = None
    with patch.object(handler.charm, "update_config"):
        harness.set_leader(True)
    for key in ("operator-password", "replication-password", "rewind-password"):
        assert handler.state.get_secret("app", key)


def test_on_leader_elected_adopts_configured_passwords(handler, harness):
    handler.state.config = Mock()
    handler.state.config.system_users = "secret:1"
    with (
        patch.object(
            type(handler.state),
            "get_secret_from_id",
            return_value={"operator-password": "configured"},
        ),
        patch.object(handler.charm, "update_config"),
    ):
        harness.set_leader(True)
    assert handler.state.get_secret("app", "operator-password") == "configured"


def test_on_leader_elected_defers_on_unreadable_system_secret(handler, harness):
    handler.state.config = Mock()
    handler.state.config.system_users = "secret:broken"
    event = Mock()
    with (
        patch.object(
            type(handler.state),
            "get_secret_from_id",
            side_effect=ModelError("unreadable"),
        ),
        patch.object(type(handler.state), "has_raft_keys", Mock(return_value=True)),
        patch.object(handler.membership_manager, "raft_reinitialisation") as _reinit,
    ):
        handler._on_leader_elected(event)
        event.defer.assert_called_once()
        # The flow still proceeds to the raft recovery gate (passwords generated).
        _reinit.assert_called_once()


def test_update_status_gates_on_uninitialised_cluster(handler, harness):
    with (
        patch.object(
            type(handler.state),
            "has_raft_keys",
            Mock(return_value=False),
        ),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.is_cluster_initialised",
            new_callable=PropertyMock,
            return_value=False,
        ),
    ):
        assert handler._can_run_on_update_status() is False


def test_update_status_gates_on_raft_recovery(handler, harness):
    with patch.object(type(handler.state), "has_raft_keys", Mock(return_value=True)):
        assert handler._can_run_on_update_status() is False


def test_update_status_runs_for_s3_blocked_units(handler, harness):
    """The s3-blocked exemption compares the status MESSAGE (trunk parity).

    The port compared the StatusBase object against the message list, which
    is always unequal: the exemption was dead and update-status early-exited
    for s3-blocked units where trunk keeps running (the s3 self-heal path).
    """
    with (
        patch.object(type(handler.state), "has_raft_keys", Mock(return_value=False)),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.is_cluster_initialised",
            new_callable=PropertyMock,
            return_value=True,
        ),
    ):
        handler.refresh_manager.refresh = Mock(in_progress=False)
        handler.state.peer.unit = SimpleNamespace(status=BlockedStatus(S3_BLOCK_MESSAGES[0]))
        assert handler._can_run_on_update_status() is True


@pytest.mark.parametrize("message", [EXTENSION_OBJECT_MESSAGE, EXTENSIONS_CHANGE_FAILED_MESSAGE])
def test_update_status_retries_blocked_extension_changes(handler, harness, message):
    with (
        patch.object(type(handler.state), "has_raft_keys", Mock(return_value=False)),
        patch(
            "single_kernel_postgresql.core.peer_relation.PostgreSQLApplication.is_cluster_initialised",
            new_callable=PropertyMock,
            return_value=True,
        ),
        patch.object(type(handler.config_manager), "reconcile_extensions") as reconcile,
        patch.object(handler, "postgresql"),
    ):
        handler.refresh_manager.refresh = Mock(in_progress=False)
        handler.state.model.unit.status = BlockedStatus(message)
        assert handler._can_run_on_update_status() is False
    reconcile.assert_called_once()


def test_storage_detaching_noop_on_scale_down(handler, harness):
    with patch.object(
        type(handler.state.application),
        "planned_units",
        new_callable=PropertyMock,
        return_value=2,
    ):
        handler._on_storage_detaching(Mock())
    handler.observer_manager.stop_observer.assert_not_called()
    handler.backup_manager.stop_log_rotation.assert_not_called()


def test_storage_detaching_stops_on_teardown(handler, harness):
    with (
        patch.object(
            type(handler.state.application),
            "planned_units",
            new_callable=PropertyMock,
            return_value=0,
        ),
        patch("single_kernel_postgresql.events.postgresql.snap.stop") as stop,
    ):
        handler._on_storage_detaching(Mock())
    stop.assert_called_once_with("charmed-postgresql", disable=True)
    handler.observer_manager.stop_observer.assert_called_once()
    handler.backup_manager.stop_log_rotation.assert_called_once()


def test_check_stanza_message_is_an_s3_block_message():
    """The check-stanza failure message is appended to S3_BLOCK_MESSAGES (lock)."""
    assert FAILED_TO_CHECK_STANZA_ERROR_MESSAGE in S3_BLOCK_MESSAGES


def test_process_recovery_propagates_running_probe_failure(request):
    member_inactive = PatroniManager.member_inactive
    handler = request.getfixturevalue("handler")
    error = snap.TimeoutError("snapd query timed out")
    with (
        patch.object(PatroniManager, "member_inactive", member_inactive),
        patch.object(
            type(handler.membership_manager.state.application),
            "members_ips",
            new_callable=PropertyMock,
            return_value={handler.state.unit_ip},
        ),
        patch("single_kernel_postgresql.workload.vm.service_states", side_effect=error) as query,
        patch("single_kernel_postgresql.events.postgresql.os.listdir") as listdir,
        patch("single_kernel_postgresql.events.postgresql.os.rename") as rename,
        patch.object(handler.patroni_manager, "restart_patroni") as restart,
        pytest.raises(snap.TimeoutError) as caught,
    ):
        handler._handle_processes_failures()
    assert caught.value is error
    query.assert_called_once_with("charmed-postgresql")
    listdir.assert_not_called()
    rename.assert_not_called()
    restart.assert_not_called()
    handler.observer_manager.start_observer.assert_not_called()
