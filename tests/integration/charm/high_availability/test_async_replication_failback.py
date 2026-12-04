#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Regression test for DPE-12082.

The ex-primary cluster must re-join as a standby cluster after a failback: force-stop
the primary cluster, force-promote the standby, then restore the primary's machines.
Before the fix, the restored side split into divergent Patroni raft groups — the Juju
leader bootstrapped a single-member raft (no partner_addrs on its first standby start)
and a non-leader unit whose Patroni came up before the standby leader existed got
stranded in its own raft realm, deferring forever on
"standby leader hasn't started yet".
"""

import logging
import subprocess
from collections.abc import Generator

import jubilant
import pytest
import requests
from jubilant import Juju

from tests.integration.charm.helpers import get_db_standby_leader_unit
from tests.integration.helpers.juju import (
    get_app_leader,
    get_unit_address,
    split_model,
    wait_for_apps_status,
    wait_resilient,
)

DB_APP_1 = "db1"
DB_APP_2 = "db2"

MINUTE_SECS = 60

pytestmark = pytest.mark.vm_only

logging.getLogger("jubilant.wait").setLevel(logging.WARNING)


@pytest.fixture(scope="module")
def first_model(juju: Juju) -> Generator:
    """Return the first (primary cluster) model."""
    yield juju.model


@pytest.fixture(scope="module")
def second_model(juju: Juju, request: pytest.FixtureRequest) -> Generator:
    """Create and return the second (standby cluster) model."""
    model_name = f"{juju.model}-other"

    logging.info(f"Creating model: {model_name}")
    juju.add_model(model_name)

    yield model_name
    if request.config.getoption("--keep-models"):
        return

    logging.info(f"Destroying model: {model_name}")
    juju.destroy_model(model_name, destroy_storage=True, force=True)


def test_deploy(first_model: str, architecture: str, second_model: str, charm: str) -> None:
    """Deploy a PostgreSQL cluster in each model."""
    configuration = {"profile": "testing"}
    constraints = {"arch": architecture}

    model_1 = Juju(model=first_model)
    model_1.deploy(
        charm=charm,
        app=DB_APP_1,
        base="ubuntu@24.04",
        config=configuration,
        constraints=constraints,
        num_units=3,
    )
    model_2 = Juju(model=second_model)
    model_2.deploy(
        charm=charm,
        app=DB_APP_2,
        base="ubuntu@24.04",
        config=configuration,
        constraints=constraints,
        num_units=3,
    )

    model_1.wait(
        ready=wait_for_apps_status(jubilant.all_active, DB_APP_1), timeout=20 * MINUTE_SECS
    )
    model_2.wait(
        ready=wait_for_apps_status(jubilant.all_active, DB_APP_2), timeout=20 * MINUTE_SECS
    )


def test_async_relate_and_replicate(first_model: str, second_model: str) -> None:
    """Relate the two clusters and start replication, making db2 a standby cluster."""
    model_1 = Juju(model=first_model)
    model_2 = Juju(model=second_model)

    model_1.offer(DB_APP_1, endpoint="replication-offer")

    controller, first_model_name = split_model(first_model)
    model_2.consume(f"{first_model_name}.{DB_APP_1}", controller=controller)
    model_2.integrate(DB_APP_1, f"{DB_APP_2}:replication")

    model_1.wait(
        ready=wait_for_apps_status(jubilant.any_active, DB_APP_1), timeout=10 * MINUTE_SECS
    )
    model_2.wait(
        ready=wait_for_apps_status(jubilant.any_active, DB_APP_2), timeout=10 * MINUTE_SECS
    )

    model_1.run(
        unit=get_app_leader(model_1, DB_APP_1), action="create-replication", wait=5 * MINUTE_SECS
    ).raise_on_failure()

    model_1.wait(
        ready=wait_for_apps_status(jubilant.all_active, DB_APP_1), timeout=20 * MINUTE_SECS
    )
    model_2.wait(
        ready=wait_for_apps_status(jubilant.all_active, DB_APP_2), timeout=20 * MINUTE_SECS
    )

    # db2 must now be the read-only standby cluster.
    assert get_db_standby_leader_unit(model_2, DB_APP_2)


def test_failback_rejoin(first_model: str, second_model: str) -> None:
    """Force-stop the primary cluster, promote the standby, restore the primary.

    DPE-12082: every restored unit must re-join the SAME standby cluster raft and
    reach an active state with a running standby leader — no unit may stay behind
    waiting for a standby leader that its own divergent raft view cannot see.
    """
    model_1 = Juju(model=first_model)
    model_2 = Juju(model=second_model)

    # Resolve every db1 unit's LXD machine (container) while the units are reachable.
    status = model_1.status()
    machines = [
        status.machines[unit.machine].instance_id for unit in status.get_units(DB_APP_1).values()
    ]

    logging.info(f"Simulating the primary-side outage by force-stopping: {machines}")
    for machine in machines:
        subprocess.run(["lxc", "stop", "--force", machine], check=True)

    logging.info("Force-promoting the standby cluster while the primary is down")
    model_2.run(
        unit=get_app_leader(model_2, DB_APP_2),
        action="promote-to-primary",
        params={"scope": "cluster", "force": True},
        wait=10 * MINUTE_SECS,
    ).raise_on_failure()
    wait_resilient(
        model_2,
        ready=wait_for_apps_status(jubilant.all_active, DB_APP_2),
        timeout=20 * MINUTE_SECS,
    )

    logging.info(f"Restoring the ex-primary cluster: {machines}")
    for machine in machines:
        subprocess.run(["lxc", "start", machine], check=True)

    # Without the DPE-12082 fixes the restored side strands units in a divergent
    # raft group and this wait times out.
    wait_resilient(
        model_1,
        ready=wait_for_apps_status(jubilant.all_active, DB_APP_1),
        timeout=30 * MINUTE_SECS,
    )

    # The restored cluster must be a standby cluster with a running standby leader,
    # and EVERY unit must see the SAME raft realm from its own local view: one
    # standby_leader, every member running or streaming (DPE-12082).
    standby_leader = get_db_standby_leader_unit(model_1, DB_APP_1)
    assert standby_leader
    for unit in model_1.status().get_units(DB_APP_1):
        members = requests.get(
            f"https://{get_unit_address(model_1, unit)}:8008/cluster", verify=False
        ).json()["members"]
        assert any(member["role"] == "standby_leader" for member in members), (
            f"{unit}: no standby_leader in its local DCS view — divergent raft realm"
        )
        assert all(member["state"] in ("running", "streaming") for member in members), (
            f"{unit}: raft member not streaming: {members}"
        )
