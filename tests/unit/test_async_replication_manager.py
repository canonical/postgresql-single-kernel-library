# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.
"""Unit tests for the async-replication data-plane manager."""

import json
from datetime import UTC, datetime
from unittest.mock import Mock, PropertyMock, call, patch

import pytest
from ops import ModelError, SecretNotFoundError
from single_kernel_postgresql.config.enums import Substrates
from single_kernel_postgresql.config.literals import (
    APP_SCOPE,
    ASYNC_SHARED_SECRET_ID_KEY,
    PEER_RELATION,
    REPLICATION_CONSUMER_RELATION,
    REPLICATION_OFFER_RELATION,
)
from single_kernel_postgresql.core.state import CharmState
from single_kernel_postgresql.managers.async_replication import (
    AsyncReplicationError,
    AsyncReplicationManager,
    _safe_databag_get,
)

REMOTE_APP = "other-cluster"
REMOTE_UNIT_ADDRESS = "10.9.9.9"
PRIMARY_ENDPOINT = "10.1.1.1"
PEER_IPS = {"10.0.0.2", "10.0.0.1"}


def _set_leader(harness, leader=True):
    """Set leadership without triggering the heavy leader-elected side effects."""
    with (
        harness.hooks_disabled(),
        patch.object(harness.charm.cluster_manager, "configure_system_passwords"),
        patch.object(harness.charm.config_manager, "update_config"),
    ):
        harness.set_leader(leader)


def _add_relation(harness, relation_name):
    """Add an async-replication relation with one remote unit."""
    rel_id = harness.add_relation(relation_name, REMOTE_APP)
    harness.add_relation_unit(rel_id, f"{REMOTE_APP}/0")
    return rel_id


def _update_peer_app_data(harness, data):
    """Write into this application's peer databag."""
    peer_rel_id = harness.model.get_relation(PEER_RELATION).id
    harness.update_relation_data(peer_rel_id, harness.charm.app.name, data)


def _update_peer_unit_data(harness, data):
    """Write into this unit's peer databag."""
    peer_rel_id = harness.model.get_relation(PEER_RELATION).id
    harness.update_relation_data(peer_rel_id, harness.charm.model.unit.name, data)


def _create_app_secret(harness, content=None):
    """Create the peer app secret holding the internal credentials."""
    label = f"{PEER_RELATION}.{harness.charm.app.name}.app"
    return harness.charm.model.app.add_secret(
        content=content or {"operator-password": "pw", "user-password": "pw"}, label=label
    )


@pytest.fixture
def manager(harness):
    """A leader charm with the cluster initialised and the manager under test.

    Framework hooks stay disabled: these tests exercise the data plane directly, so
    relation-data updates must not drive the events handler flow.
    """
    harness.disable_hooks()
    _set_leader(harness)
    with harness.hooks_disabled():
        _update_peer_app_data(harness, {"cluster_initialised": "True"})
    with patch.object(AsyncReplicationManager, "_get_unit_ip", return_value="10.0.0.5"):
        # The K8s unit IP comes from /etc/hosts, which the test host does not model.
        yield AsyncReplicationManager(
            state=harness.charm.state,
            workload=harness.charm.workload,
            patroni_manager=harness.charm.patroni_manager,
            update_config=Mock(return_value=True),
            set_unit_status=Mock(),
            set_primary_status_message=Mock(),
            set_app_status=Mock(),
            create_pgdata=Mock(),
            fix_leader_annotation=Mock(return_value=False),
            re_emit_relation_changed=Mock(),
            k8s_manager=Mock(),
            watcher=None,
        )


def _unreadable(databag):
    """Make a databag's reads raise ModelError, as a force-removed dead DC does."""
    return patch.object(databag, "get", side_effect=ModelError)


# _safe_databag_get


def test_safe_databag_get_returns_the_value():
    assert _safe_databag_get({"key": "value"}, "key") == "value"


def test_safe_databag_get_returns_default_when_key_is_missing():
    assert _safe_databag_get({}, "key", "fallback") == "fallback"
    assert _safe_databag_get({}, "key") is None


def test_safe_databag_get_treats_unreadable_databag_as_key_absent():
    databag = Mock()
    databag.get.side_effect = ModelError
    assert _safe_databag_get(databag, "key", "fallback") == "fallback"


# primary-cluster resolution


def test_primary_cluster_is_the_highest_counter_application(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(rel_id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    _update_peer_app_data(harness, {"promoted-cluster-counter": "0"})

    primary = manager.get_primary_cluster()
    assert primary.name == REMOTE_APP
    assert not manager.is_primary_cluster()
    assert manager.get_highest_promoted_cluster_counter_value() == "3"


def test_primary_cluster_resolution_favors_the_local_counter(harness, manager):
    _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(
        harness.model.get_relation(REPLICATION_OFFER_RELATION).id,
        REMOTE_APP,
        {"promoted-cluster-counter": "3"},
    )
    _update_peer_app_data(harness, {"promoted-cluster-counter": "5"})

    assert manager.get_primary_cluster() is harness.charm.model.app
    assert manager.is_primary_cluster()
    assert manager.get_highest_promoted_cluster_counter_value() == "5"


def test_primary_cluster_resolution_skips_unreadable_remote(harness, manager):
    _add_relation(harness, REPLICATION_OFFER_RELATION)
    relation = harness.model.get_relation(REPLICATION_OFFER_RELATION)
    harness.update_relation_data(relation.id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    _update_peer_app_data(harness, {"promoted-cluster-counter": "5"})
    with _unreadable(relation.data[relation.app]):
        assert manager.get_primary_cluster() is harness.charm.model.app
        assert manager.is_primary_cluster()
        assert manager.get_highest_promoted_cluster_counter_value() == "5"


def test_primary_cluster_resolution_tolerates_empty_counters(harness, manager):
    """Empty stored counters are legal (teardown leftovers) and resolve to no primary.

    The Harness drops empty-string values, so the stored-empty case is simulated at
    the databag-read level on both sides.
    """
    _add_relation(harness, REPLICATION_OFFER_RELATION)
    relation = harness.model.get_relation(REPLICATION_OFFER_RELATION)
    peer_databag = harness.model.get_relation(PEER_RELATION).data[harness.model.app]
    with (
        patch.object(
            relation.data[relation.app],
            "get",
            side_effect=lambda key, default="0": (
                "" if key == "promoted-cluster-counter" else default
            ),
        ),
        patch.object(
            peer_databag,
            "get",
            side_effect=lambda key, default="0": (
                "" if key == "promoted-cluster-counter" else default
            ),
        ),
    ):
        assert manager.get_primary_cluster() is None
        assert manager.get_highest_promoted_cluster_counter_value() == "0"


# endpoints


def test_standby_sees_the_primary_cluster_endpoints(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(rel_id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    harness.update_relation_data(rel_id, f"{REMOTE_APP}/0", {"unit-address": REMOTE_UNIT_ADDRESS})

    assert manager.get_all_primary_cluster_endpoints() == [REMOTE_UNIT_ADDRESS]
    assert manager.get_standby_endpoints() == []
    assert manager.get_primary_cluster_endpoint() is None


def test_primary_sees_the_standby_endpoints(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(rel_id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    harness.update_relation_data(rel_id, f"{REMOTE_APP}/0", {"unit-address": REMOTE_UNIT_ADDRESS})
    _update_peer_app_data(harness, {"promoted-cluster-counter": "5"})

    assert manager.get_standby_endpoints() == [REMOTE_UNIT_ADDRESS]
    assert manager.get_all_primary_cluster_endpoints() == []


def test_standby_reads_the_primary_cluster_endpoint(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(rel_id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    harness.update_relation_data(
        rel_id, REMOTE_APP, {"primary-cluster-data": json.dumps({"endpoint": PRIMARY_ENDPOINT})}
    )

    assert manager.get_primary_cluster_endpoint() == PRIMARY_ENDPOINT


def test_remote_unit_addresses_skip_unreadable_units(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.add_relation_unit(rel_id, f"{REMOTE_APP}/1")
    harness.update_relation_data(rel_id, f"{REMOTE_APP}/0", {"unit-address": REMOTE_UNIT_ADDRESS})
    relation = harness.model.get_relation(REPLICATION_OFFER_RELATION)
    dead_unit = next(u for u in relation.units if u.name == f"{REMOTE_APP}/1")

    with _unreadable(relation.data[dead_unit]):
        assert manager._remote_unit_addresses() == [REMOTE_UNIT_ADDRESS]


def test_endpoints_without_relation(harness, manager):
    assert manager.get_standby_endpoints() == []
    assert manager.get_primary_cluster_endpoint() is None
    with pytest.raises(AsyncReplicationError):
        manager.get_all_primary_cluster_endpoints()


# partner addresses


def test_get_partner_addresses_following_the_primary(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(rel_id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    _update_peer_unit_data(harness, {"unit-promoted-cluster-counter": "3"})

    with patch.object(
        CharmState, "peer_members_ips", new_callable=PropertyMock, return_value=PEER_IPS
    ):
        assert manager.get_partner_addresses() == ["10.0.0.1", "10.0.0.2"]


def test_get_partner_addresses_not_following_the_primary(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(rel_id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    _update_peer_unit_data(harness, {"unit-promoted-cluster-counter": "2"})

    with patch.object(
        CharmState, "peer_members_ips", new_callable=PropertyMock, return_value=PEER_IPS
    ):
        assert manager.get_partner_addresses() == []


# secrets


def test_get_secret_references_the_persisted_id(harness, manager):
    _create_app_secret(harness)
    secret_id = harness.add_model_secret(
        owner=harness.charm.app.name,
        content={"operator-password": "pw", "user-password": "pw"},
    )
    _update_peer_app_data(harness, {ASYNC_SHARED_SECRET_ID_KEY: secret_id})

    secret = manager.get_shared_secret()

    assert secret.id == secret_id
    assert secret.peek_content() == {"operator-password": "pw", "user-password": "pw"}


def test_get_secret_leader_creates_the_shared_secret(harness, manager):
    _create_app_secret(harness)

    secret = manager.get_shared_secret()

    assert secret is not None
    assert harness.charm.state.application.data[ASYNC_SHARED_SECRET_ID_KEY] == secret.id
    assert secret.peek_content() == {"operator-password": "pw", "user-password": "pw"}


def test_get_secret_non_leader_without_id_returns_none(harness, manager):
    _set_leader(harness, leader=False)
    _create_app_secret(harness)

    assert manager.get_shared_secret() is None
    assert ASYNC_SHARED_SECRET_ID_KEY not in harness.charm.state.application.data


def test_get_secret_adopts_the_own_published_id(harness, manager):
    _create_app_secret(harness)
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    secret_id = harness.add_model_secret(
        owner=harness.charm.app.name, content={"operator-password": "pw"}
    )
    harness.update_relation_data(
        rel_id,
        harness.charm.app.name,
        {"primary-cluster-data": json.dumps({"secret-id": secret_id})},
    )

    secret = manager.get_shared_secret()

    assert secret.id == secret_id
    assert harness.charm.state.application.data[ASYNC_SHARED_SECRET_ID_KEY] == secret_id


def test_update_internal_secret_syncs_credentials(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    secret_id = harness.add_model_secret(
        owner=harness.charm.app.name,
        content={"replication-password": "pw", "operator-password": "pw2"},
    )
    harness.update_relation_data(
        rel_id,
        REMOTE_APP,
        {
            "primary-cluster-data": json.dumps({
                "endpoint": PRIMARY_ENDPOINT,
                "secret-id": secret_id,
            })
        },
    )
    with patch.object(harness.charm.state, "set_secret") as set_secret:
        assert manager._update_internal_secret() is True

    set_secret.assert_has_calls([
        call(APP_SCOPE, "replication-password", "pw"),
        call(APP_SCOPE, "operator-password", "pw2"),
    ])


def test_update_internal_secret_without_published_secret_id(harness, manager):
    _add_relation(harness, REPLICATION_OFFER_RELATION)
    with patch.object(harness.charm.state, "set_secret") as set_secret:
        assert manager._update_internal_secret() is False
    set_secret.assert_not_called()


def test_update_internal_secret_missing_secret(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(
        rel_id,
        REMOTE_APP,
        {"primary-cluster-data": json.dumps({"secret-id": "secret:missing"})},
    )
    with patch.object(type(harness.charm.model), "get_secret", side_effect=SecretNotFoundError):
        assert manager._update_internal_secret() is False


# stale promotion recovery


def _peer_app_databag(harness):
    """The raw peer databag of this application."""
    peer_rel_id = harness.model.get_relation(PEER_RELATION).id
    return harness.get_relation_data(peer_rel_id, harness.charm.app.name)


def test_clear_stale_promotion_is_a_noop_for_non_leaders(harness, manager):
    _set_leader(harness, leader=False)
    _update_peer_app_data(harness, {"promoted-cluster-counter": "2"})

    manager.clear_stale_promotion()

    assert _peer_app_databag(harness)["promoted-cluster-counter"] == "2"
    manager.update_config.assert_not_called()


def test_clear_stale_promotion_ignores_standby_counters(harness, manager):
    for counter, expected in [("", None), ("0", "0")]:
        _update_peer_app_data(harness, {"promoted-cluster-counter": counter})
        manager.clear_stale_promotion()
        databag = _peer_app_databag(harness)
        if expected is None:
            # Juju drops empty values: a cleared counter reads as key-absent.
            assert "promoted-cluster-counter" not in databag
        else:
            assert databag["promoted-cluster-counter"] == expected
        manager.update_config.assert_not_called()


def test_clear_stale_promotion_clears_unmirrored_counter(harness, manager):
    _update_peer_app_data(harness, {"promoted-cluster-counter": "2"})

    manager.clear_stale_promotion()

    assert "promoted-cluster-counter" not in _peer_app_databag(harness)
    manager.update_config.assert_called_once()


def test_clear_stale_promotion_keeps_mirrored_counter(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    _update_peer_app_data(harness, {"promoted-cluster-counter": "2"})
    harness.update_relation_data(rel_id, harness.charm.app.name, {"promoted-cluster-counter": "2"})

    manager.clear_stale_promotion()

    assert _peer_app_databag(harness)["promoted-cluster-counter"] == "2"
    manager.update_config.assert_not_called()


def test_clear_stale_promotion_clears_when_mirror_is_unreadable(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    _update_peer_app_data(harness, {"promoted-cluster-counter": "2"})
    harness.update_relation_data(rel_id, harness.charm.app.name, {"promoted-cluster-counter": "2"})
    relation = harness.model.get_relation(REPLICATION_OFFER_RELATION)

    with _unreadable(relation.data[harness.charm.model.app]):
        manager.clear_stale_promotion()

    assert "promoted-cluster-counter" not in _peer_app_databag(harness)
    manager.update_config.assert_called_once()


# relation data publication


def test_update_async_replication_data_publishes_the_unit_address(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(rel_id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    relation = harness.model.get_relation(REPLICATION_OFFER_RELATION)

    with patch.object(AsyncReplicationManager, "_get_unit_ip", return_value="10.1.1.5"):
        manager.update_async_replication_data()

    expected_ip = (
        "10.1.1.5"
        if harness.charm.state.substrate.value == "k8s"
        else (harness.charm.state.replication_offer_ip)
    )
    assert relation.data[harness.charm.model.unit]["unit-address"] == expected_ip
    assert "primary-cluster-data" not in relation.data[harness.charm.model.app]


def test_update_async_replication_data_publishes_the_consumer_address(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_CONSUMER_RELATION)
    harness.update_relation_data(rel_id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    relation = harness.model.get_relation(REPLICATION_CONSUMER_RELATION)

    with patch.object(AsyncReplicationManager, "_get_unit_ip", return_value="10.1.1.5"):
        manager.update_async_replication_data()

    expected_ip = (
        "10.1.1.5"
        if harness.charm.state.substrate.value == "k8s"
        else (harness.charm.state.replication_consumer_ip)
    )
    assert relation.data[harness.charm.model.unit]["unit-address"] == expected_ip


def test_update_async_replication_data_as_primary(harness, manager):
    rel_id = _add_relation(harness, REPLICATION_OFFER_RELATION)
    harness.update_relation_data(rel_id, REMOTE_APP, {"promoted-cluster-counter": "3"})
    _update_peer_app_data(harness, {"promoted-cluster-counter": "5"})
    relation = harness.model.get_relation(REPLICATION_OFFER_RELATION)
    secret = Mock(id="secret:x")

    with (
        patch.object(AsyncReplicationManager, "_get_unit_ip", return_value="10.1.1.5"),
        patch.object(
            AsyncReplicationManager,
            "primary_cluster_endpoint",
            new_callable=PropertyMock,
            return_value=PRIMARY_ENDPOINT,
        ),
        patch.object(AsyncReplicationManager, "get_shared_secret", return_value=secret),
    ):
        manager.update_async_replication_data()

    data = json.loads(relation.data[harness.charm.model.app]["primary-cluster-data"])
    assert data["endpoint"] == PRIMARY_ENDPOINT
    assert data["secret-id"] == "secret:x"
    secret.grant.assert_called_once_with(relation)


def test_update_primary_cluster_data_writes_the_counter_everywhere(harness, manager):
    _add_relation(harness, REPLICATION_OFFER_RELATION)
    relation = harness.model.get_relation(REPLICATION_OFFER_RELATION)
    secret = Mock(id="secret:x")

    with (
        patch.object(
            AsyncReplicationManager,
            "primary_cluster_endpoint",
            new_callable=PropertyMock,
            return_value=PRIMARY_ENDPOINT,
        ),
        patch.object(AsyncReplicationManager, "get_shared_secret", return_value=secret),
    ):
        manager.update_primary_cluster_data(promoted_cluster_counter=4, system_identifier="sys-1")

    app_databag = relation.data[harness.charm.model.app]
    assert app_databag["promoted-cluster-counter"] == "4"
    peer_relation = harness.model.get_relation(PEER_RELATION)
    assert peer_relation.data[harness.charm.app]["promoted-cluster-counter"] == "4"
    assert json.loads(app_databag["primary-cluster-data"]) == {
        "endpoint": PRIMARY_ENDPOINT,
        "secret-id": "secret:x",
        "system-id": "sys-1",
    }
    secret.grant.assert_called_once_with(relation)


def test_update_primary_cluster_data_on_the_consumer_side(harness, manager):
    _add_relation(harness, REPLICATION_CONSUMER_RELATION)
    relation = harness.model.get_relation(REPLICATION_CONSUMER_RELATION)

    with (
        patch.object(
            AsyncReplicationManager,
            "primary_cluster_endpoint",
            new_callable=PropertyMock,
            return_value=PRIMARY_ENDPOINT,
        ),
        patch.object(AsyncReplicationManager, "get_shared_secret") as get_secret,
    ):
        manager.update_primary_cluster_data()

    data = json.loads(relation.data[harness.charm.model.app]["primary-cluster-data"])
    assert data == {"endpoint": PRIMARY_ENDPOINT}
    get_secret.assert_not_called()


def _offer_relation(harness):
    rel_id = harness.add_relation(REPLICATION_OFFER_RELATION, REMOTE_APP)
    harness.add_relation_unit(rel_id, f"{REMOTE_APP}/0")
    return harness.charm.model.relations[REPLICATION_OFFER_RELATION][0]


def test_update_async_replication_data_survives_a_stale_relation(harness, manager):
    """A torn relation cached on the manager must not crash the update."""
    stale = _offer_relation(harness)
    harness.remove_relation(stale.id)
    with patch.object(
        AsyncReplicationManager, "async_relation", new_callable=PropertyMock, return_value=stale
    ):
        manager.update_async_replication_data()


def test_update_primary_cluster_data_survives_a_stale_relation(harness, manager):
    """A torn relation cached on the manager must not crash the primary-data write."""
    stale = _offer_relation(harness)
    harness.remove_relation(stale.id)
    with (
        patch.object(
            AsyncReplicationManager,
            "async_relation",
            new_callable=PropertyMock,
            return_value=stale,
        ),
        patch.object(
            AsyncReplicationManager,
            "primary_cluster_endpoint",
            new_callable=PropertyMock,
            return_value=PRIMARY_ENDPOINT,
        ),
        patch.object(AsyncReplicationManager, "get_shared_secret", return_value=None),
    ):
        manager.update_primary_cluster_data(promoted_cluster_counter=4)


def test_get_shared_secret_returns_none_when_the_label_secret_is_missing(harness, manager):
    """A missing peer app secret must read as 'not created yet', not crash."""
    assert manager.get_shared_secret() is None


# -- DPE-12082: standby rejoin gating ------------------------------------------


def test_wait_for_standby_leader_reinitialises_raft_on_a_wrong_group_view(
    harness, manager, substrate
):
    """A local view with members but no standby_leader role, plus a DCS config.

    without standby_cluster, is a divergent realm.

    The unit must wipe its raft data and rejoin fresh (DPE-12082).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    _set_leader(harness, leader=False)
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "get_standby_leader", return_value=None),
        patch.object(manager.patroni_manager, "is_member_isolated", False),
        patch.object(manager.patroni_manager, "local_view_has_standby_leader", return_value=False),
        patch.object(manager.patroni_manager, "local_dcs_is_standby_cluster", return_value=False),
        patch.object(manager.patroni_manager, "stop_patroni", return_value=True) as stop,
        patch.object(manager.patroni_manager, "start_patroni", return_value=True) as start,
        patch.object(manager.workload, "remove_raft_state") as remove_raft_state,
    ):
        assert manager._wait_for_standby_leader(event) is True
    remove_raft_state.assert_called_once()
    stop.assert_called_once()
    start.assert_called_once()
    assert manager.state.peer.data.get("last-raft-reinit")
    event.defer.assert_called_once()


def test_wait_for_standby_leader_does_not_reinitialise_a_healthy_realm_during_an_outage(
    harness, manager, substrate
):
    """A realm whose DCS config still carries standby_cluster is the correct realm.

    The /cluster standby_leader role is recomputed from the expiring DCS leader
    key, so a >TTL standby-leader outage makes every healthy member's view look
    like the divergent signature. The DCS-config check must veto the reinit
    (DPE-12082 follow-up review).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    _set_leader(harness, leader=False)
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "get_standby_leader", return_value=None),
        patch.object(manager.patroni_manager, "is_member_isolated", False),
        patch.object(manager.patroni_manager, "local_view_has_standby_leader", return_value=False),
        patch.object(manager.patroni_manager, "local_dcs_is_standby_cluster", return_value=True),
        patch.object(manager.workload, "remove_raft_state") as remove_raft_state,
    ):
        assert manager._wait_for_standby_leader(event) is True
    remove_raft_state.assert_not_called()
    event.defer.assert_called_once()


def test_wait_for_standby_leader_does_not_reinitialise_when_the_dcs_view_is_unknown(
    harness, manager, substrate
):
    """An unreachable local /config must read as unknown: no reinit on uncertainty."""
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    _set_leader(harness, leader=False)
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "get_standby_leader", return_value=None),
        patch.object(manager.patroni_manager, "is_member_isolated", False),
        patch.object(manager.patroni_manager, "local_view_has_standby_leader", return_value=False),
        patch.object(manager.patroni_manager, "local_dcs_is_standby_cluster", return_value=None),
        patch.object(manager.workload, "remove_raft_state") as remove_raft_state,
    ):
        assert manager._wait_for_standby_leader(event) is True
    remove_raft_state.assert_not_called()
    event.defer.assert_called_once()


def test_wait_for_standby_leader_does_not_reinitialise_when_a_standby_leader_member_exists(
    harness, manager, substrate
):
    """A standby_leader member present but not running is normal waiting.

    Not a divergent realm: no raft wipe (DPE-12082).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    _set_leader(harness, leader=False)
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "get_standby_leader", return_value=None),
        patch.object(manager.patroni_manager, "is_member_isolated", False),
        patch.object(manager.patroni_manager, "local_view_has_standby_leader", return_value=True),
        patch.object(manager.workload, "remove_raft_state") as remove_raft_state,
    ):
        assert manager._wait_for_standby_leader(event) is True
    remove_raft_state.assert_not_called()
    event.defer.assert_called_once()


def test_wait_for_standby_leader_reinit_is_debounced(harness, manager, substrate):
    """The raft reinit must not churn: within the debounce window it defers only."""
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    _set_leader(harness, leader=False)
    manager.state.peer.data.update({"last-raft-reinit": str(int(datetime.now(UTC).timestamp()))})
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "get_standby_leader", return_value=None),
        patch.object(manager.patroni_manager, "is_member_isolated", False),
        patch.object(manager.patroni_manager, "local_view_has_standby_leader", return_value=False),
        patch.object(manager.patroni_manager, "local_dcs_is_standby_cluster", return_value=False),
        patch.object(manager.workload, "remove_raft_state") as remove_raft_state,
    ):
        assert manager._wait_for_standby_leader(event) is True
    remove_raft_state.assert_not_called()
    event.defer.assert_called_once()


def test_wait_for_standby_leader_never_reinitialises_on_k8s(harness, manager, substrate):
    """The raft reinit is VM-only: on K8s the wait defers without touching Patroni."""
    if substrate == Substrates.VM:
        pytest.skip("K8s-only behaviour")
    _set_leader(harness, leader=False)
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "get_standby_leader", return_value=None),
        patch.object(manager.patroni_manager, "is_member_isolated", False),
        patch.object(manager.patroni_manager, "local_view_has_standby_leader", return_value=False),
        patch.object(manager.patroni_manager, "stop_patroni", return_value=True) as stop,
    ):
        assert manager._wait_for_standby_leader(event) is True
    stop.assert_not_called()
    event.defer.assert_called_once()


def test_handle_leader_database_start_restarts_patroni_once_partners_render(
    harness, manager, substrate
):
    """The standby leader's raft must be restarted once partners render.

    Patroni consumes raft partner_addrs at process start only, and the leader's
    first start rendered none (DPE-12082).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    event = Mock()
    with (
        patch.object(manager, "get_partner_addresses", return_value=["10.0.0.1", "10.0.0.2"]),
        patch.object(manager.patroni_manager, "restart_patroni", return_value=True) as restart,
    ):
        assert manager._handle_leader_database_start(event) is False
        restart.assert_called_once()
        assert manager.state.peer.data.get("raft-partners-restarted") == "True"
        # The restart is one-shot per conversion.
        assert manager._handle_leader_database_start(event) is False
        restart.assert_called_once()


def test_handle_leader_database_start_retries_the_restart_when_it_fails(
    harness, manager, substrate
):
    """A failed partner restart must not consume the one-shot flag: the hook.

    raises so Juju retries with the flag still unset (DPE-12082 review).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    event = Mock()
    with (
        patch.object(manager, "get_partner_addresses", return_value=["10.0.0.1"]),
        patch.object(manager.patroni_manager, "restart_patroni", return_value=False) as restart,
    ):
        with pytest.raises(AsyncReplicationError):
            manager._handle_leader_database_start(event)
        restart.assert_called_once()
        assert manager.state.peer.data.get("raft-partners-restarted") is None


def test_handle_leader_database_start_does_not_restart_without_partners(
    harness, manager, substrate
):
    """No partner list rendered (e.g. peers unknown yet): no restart, no flag."""
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    event = Mock()
    with (
        patch.object(manager, "get_partner_addresses", return_value=[]),
        patch.object(manager.patroni_manager, "restart_patroni", return_value=True) as restart,
    ):
        assert manager._handle_leader_database_start(event) is False
    restart.assert_not_called()
    assert manager.state.peer.data.get("raft-partners-restarted") is None


def test_stop_database_clears_the_partner_restart_flag(harness, manager, substrate):
    """A new conversion must re-arm the one-shot partner restart: the flag is.

    cleared in the leader's stop branch (DPE-12082 test-adequacy follow-up).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    manager.state.peer.data.update({"raft-partners-restarted": "True"})
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "stop_patroni", return_value=True),
        patch.object(manager, "_configure_standby_cluster", return_value=True),
        patch.object(manager.workload, "clear_data_directories"),
        patch.object(manager.workload, "remove_raft_state"),
    ):
        assert manager._stop_database(event) is True
    assert manager.state.peer.data.get("raft-partners-restarted") is None


def test_reinit_failure_keeps_the_debounce_marker_unset(harness, manager, substrate):
    """A failed stop must not consume the debounce marker: the next event retries.

    the reinit immediately instead of waiting out the window (review follow-up).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    _set_leader(harness, leader=False)
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "get_standby_leader", return_value=None),
        patch.object(manager.patroni_manager, "is_member_isolated", False),
        patch.object(manager.patroni_manager, "local_view_has_standby_leader", return_value=False),
        patch.object(manager.patroni_manager, "local_dcs_is_standby_cluster", return_value=False),
        patch.object(manager.patroni_manager, "stop_patroni", return_value=False) as stop,
        patch.object(manager.patroni_manager, "start_patroni", return_value=True),
        patch.object(manager.workload, "remove_raft_state") as remove_raft_state,
    ):
        assert manager._wait_for_standby_leader(event) is True
    stop.assert_called_once()
    remove_raft_state.assert_not_called()
    assert manager.state.peer.data.get("last-raft-reinit") is None
    event.defer.assert_called_once()


def test_wait_for_standby_leader_reinit_stops_after_three_attempts(harness, manager, substrate):
    """The reinit must not restart PostgreSQL forever.

    After the attempt cap the unit waits for operator intervention (round 2).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    _set_leader(harness, leader=False)
    manager.state.peer.data.update({"raft-reinit-count": "3"})
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "get_standby_leader", return_value=None),
        patch.object(manager.patroni_manager, "is_member_isolated", False),
        patch.object(manager.patroni_manager, "local_view_has_standby_leader", return_value=False),
        patch.object(manager.patroni_manager, "local_dcs_is_standby_cluster", return_value=False),
        patch.object(manager.workload, "remove_raft_state") as remove_raft_state,
    ):
        assert manager._wait_for_standby_leader(event) is True
    remove_raft_state.assert_not_called()
    event.defer.assert_called_once()


def test_wait_for_standby_leader_resets_the_reinit_cap_when_the_realm_is_correct(
    harness, manager, substrate
):
    """A correct local realm clears the reinit attempt cap.

    A standby_leader present in the local view means the later divergence can
    still self-heal (DPE-12082 review round 2).
    """
    if substrate == Substrates.K8S:
        pytest.skip("VM-only behaviour")
    _set_leader(harness, leader=False)
    manager.state.peer.data.update({"raft-reinit-count": "3"})
    event = Mock()
    with (
        patch.object(manager.patroni_manager, "get_standby_leader", return_value=None),
        patch.object(manager.patroni_manager, "is_member_isolated", False),
        patch.object(manager.patroni_manager, "local_view_has_standby_leader", return_value=True),
        patch.object(manager.workload, "remove_raft_state") as remove_raft_state,
    ):
        assert manager._wait_for_standby_leader(event) is True
    assert manager.state.peer.data.get("raft-reinit-count") is None
    remove_raft_state.assert_not_called()
