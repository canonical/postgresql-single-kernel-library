#!/usr/bin/env python3
# Copyright 2024 Canonical Ltd.
# See LICENSE file for licensing details.

import logging
import time
from collections.abc import Generator

import jubilant
import pytest
from jubilant import Juju
from single_kernel_postgresql.config.enums import Substrates
from tenacity import Retrying, stop_after_attempt, stop_after_delay, wait_fixed

from tests.integration.charm.helpers import (
    get_db_max_written_value,
    get_db_primary_unit,
    get_db_standby_leader_unit,
)
from tests.integration.helpers.juju import (
    StatusFn,
    get_app_leader,
    get_app_units,
    retry_if_cli_error,
    split_model,
    wait_for_apps_status,
)

DB_APP_1 = "db1"
DB_APP_2 = "db2"
DB_TEST_APP_NAME = "postgresql-test-app"
DB_TEST_APP_1 = "test-app1"
DB_TEST_APP_2 = "test-app2"

MINUTE_SECS = 60

logging.getLogger("jubilant.wait").setLevel(logging.WARNING)


@pytest.fixture(scope="module")
def first_model(juju: Juju) -> Generator:
    """Return the first model."""
    yield juju.model


@pytest.fixture(scope="module")
def second_model(juju: Juju, request: pytest.FixtureRequest) -> Generator:
    """Create and return the second model, on the same controller as the first one."""
    controller, name = split_model(juju.model)
    model_name = f"{name}-other"

    logging.info(f"Creating model: {model_name}")
    other = Juju()
    other.add_model(model_name, controller=controller)

    yield other.model
    if request.config.getoption("--keep-models"):
        return

    logging.info(f"Destroying model: {model_name}")
    Juju().destroy_model(other.model, destroy_storage=True, force=True)


@pytest.fixture()
def first_model_continuous_writes(first_model: str) -> Generator:
    """Starts continuous writes to the cluster for a test and clear the writes at the end."""
    model_1 = Juju(model=first_model)
    application_unit = get_app_leader(model_1, DB_TEST_APP_1)

    logging.info("Clearing continuous writes")
    model_1.run(
        unit=application_unit, action="clear-continuous-writes", wait=120
    ).raise_on_failure()

    logging.info("Starting continuous writes")

    for attempt in Retrying(stop=stop_after_attempt(10), reraise=True):
        with attempt:
            result = model_1.run(unit=application_unit, action="start-continuous-writes")
            result.raise_on_failure()

            assert result.results["result"] == "True"

    yield

    logging.info("Clearing continuous writes")
    model_1.run(
        unit=application_unit, action="clear-continuous-writes", wait=120
    ).raise_on_failure()


def test_deploy(
    first_model: str,
    second_model: str,
    charm: str,
    charm_resources,
    architecture: str,
    substrate: Substrates,
) -> None:
    """Simple test to ensure that the database application charms get deployed."""
    configuration = {"profile": "testing"}
    constraints = {"arch": architecture}

    logging.info("Deploying postgresql clusters")
    model_1 = Juju(model=first_model)
    model_1.deploy(
        charm=charm,
        app=DB_APP_1,
        base="ubuntu@24.04",
        config=configuration,
        constraints=constraints,
        resources=charm_resources,
        num_units=3,
        trust=substrate == Substrates.K8S,
    )
    model_2 = Juju(model=second_model)
    model_2.deploy(
        charm=charm,
        app=DB_APP_2,
        base="ubuntu@24.04",
        config=configuration,
        constraints=constraints,
        resources=charm_resources,
        num_units=3,
        trust=substrate == Substrates.K8S,
    )

    logging.info("Deploying test application")
    model_1.deploy(
        charm=DB_TEST_APP_NAME,
        app=DB_TEST_APP_1,
        base="ubuntu@24.04",
        channel="latest/edge",
        num_units=1,
        constraints=constraints,
    )
    model_2.deploy(
        charm=DB_TEST_APP_NAME,
        app=DB_TEST_APP_2,
        base="ubuntu@24.04",
        channel="latest/edge",
        num_units=1,
        constraints=constraints,
    )

    logging.info("Relating test application")
    model_1.integrate(f"{DB_TEST_APP_1}:database", f"{DB_APP_1}:database")
    model_2.integrate(f"{DB_TEST_APP_2}:database", f"{DB_APP_2}:database")

    logging.info("Waiting for the applications to settle")
    retry_if_cli_error(
        lambda: model_1.wait(
            ready=wait_for_apps_status(jubilant.all_active, DB_APP_1, DB_TEST_APP_1),
            timeout=20 * MINUTE_SECS,
        )
    )
    retry_if_cli_error(
        lambda: model_2.wait(
            ready=wait_for_apps_status(jubilant.all_active, DB_APP_2, DB_TEST_APP_2),
            timeout=20 * MINUTE_SECS,
        )
    )


def test_async_relate(first_model: str, second_model: str) -> None:
    """Relate the two PostgreSQL clusters."""
    logging.info("Creating offers in first model")
    model_1 = Juju(model=first_model)
    retry_if_cli_error(lambda: model_1.offer(DB_APP_1, endpoint="replication-offer"))

    logging.info("Consuming offer in second model")
    model_2 = Juju(model=second_model)
    controller, first_model_name = split_model(first_model)
    retry_if_cli_error(
        lambda: model_2.consume(f"{first_model_name}.{DB_APP_1}", controller=controller)
    )

    logging.info("Relating the two postgresql clusters")
    retry_if_cli_error(lambda: model_2.integrate(f"{DB_APP_1}", f"{DB_APP_2}:replication"))

    logging.info("Waiting for the applications to settle")
    retry_if_cli_error(
        lambda: model_1.wait(
            ready=wait_for_apps_status(jubilant.any_active, DB_APP_1),
            timeout=10 * MINUTE_SECS,
        )
    )
    retry_if_cli_error(
        lambda: model_2.wait(
            ready=wait_for_apps_status(jubilant.any_active, DB_APP_2),
            timeout=10 * MINUTE_SECS,
        )
    )


def test_create_replication(first_model: str, second_model: str) -> None:
    """Run the create-replication action and wait for the applications to settle."""
    model_1 = Juju(model=first_model)
    model_2 = Juju(model=second_model)

    logging.info("Running create replication action")
    retry_if_cli_error(
        lambda: model_1.run(
            unit=get_app_leader(model_1, DB_APP_1),
            action="create-replication",
            wait=5 * MINUTE_SECS,
        ).raise_on_failure()
    )

    logging.info("Waiting for the applications to settle")
    wait_for_replication_settled(model_1, DB_APP_1, model_2, DB_APP_2)


def test_data_replication(
    first_model: str, second_model: str, first_model_continuous_writes
) -> None:
    """Test to write to primary, and read the same data back from replicas."""
    logging.info("Testing data replication")
    model_1 = Juju(model=first_model)
    model_2 = Juju(model=second_model)
    wait_for_replication_settled(model_1, DB_APP_1, model_2, DB_APP_2)

    results = get_db_max_written_values(first_model, second_model, first_model, DB_TEST_APP_1)

    assert len(results) == 6
    assert all(results[0] == x for x in results), "Data is not consistent across units"
    assert results[0] > 1, "No data was written to the database"


def test_standby_promotion(first_model: str, second_model: str) -> None:
    """Test graceful promotion of a standby cluster to primary."""
    model_2 = Juju(model=second_model)
    model_2_postgresql_leader = get_app_leader(model_2, DB_APP_2)

    logging.info("Promoting standby cluster to primary")
    promotion_task = model_2.run(
        unit=model_2_postgresql_leader, action="promote-to-primary", params={"scope": "cluster"}
    )
    promotion_task.raise_on_failure()

    rerelate_test_app(model_2, DB_APP_2, DB_TEST_APP_2)

    model_1 = Juju(model=first_model)
    wait_for_replication_settled(model_2, DB_APP_2, model_1, DB_APP_1)

    results = get_db_max_written_values(first_model, second_model, second_model, DB_TEST_APP_2)
    assert len(results) == 6
    assert all(results[0] == x for x in results), "Data is not consistent across units"
    assert results[0] > 1, "No data was written to the database"


def test_unrelate_and_relate(first_model: str, second_model: str) -> None:
    """Test removing and re-relating the two postgresql clusters."""
    model_1 = Juju(model=first_model)
    model_2 = Juju(model=second_model)

    logging.info("Remove async relation")
    retry_if_cli_error(lambda: model_2.remove_relation(f"{DB_APP_1}", f"{DB_APP_2}:replication"))

    logging.info("Waiting for the applications to settle")
    retry_if_cli_error(
        lambda: model_1.wait(
            ready=wait_for_apps_status(jubilant.all_agents_idle, DB_APP_1),
            timeout=10 * MINUTE_SECS,
        )
    )
    retry_if_cli_error(
        lambda: model_2.wait(
            ready=wait_for_apps_status(jubilant.all_agents_idle, DB_APP_2),
            timeout=10 * MINUTE_SECS,
        )
    )

    logging.info("Re-relating the two postgresql clusters")
    retry_if_cli_error(lambda: model_2.integrate(f"{DB_APP_1}", f"{DB_APP_2}:replication"))

    retry_if_cli_error(
        lambda: model_1.wait(
            ready=wait_for_apps_status(jubilant.all_agents_idle, DB_APP_1),
            timeout=10 * MINUTE_SECS,
        )
    )
    retry_if_cli_error(
        lambda: model_2.wait(
            ready=wait_for_apps_status(jubilant.all_agents_idle, DB_APP_2),
            timeout=10 * MINUTE_SECS,
        )
    )

    logging.info("Running create replication action")
    retry_if_cli_error(
        lambda: model_1.run(
            unit=get_app_leader(model_1, DB_APP_1),
            action="create-replication",
            wait=5 * MINUTE_SECS,
        ).raise_on_failure()
    )

    rerelate_test_app(model_1, DB_APP_1, DB_TEST_APP_1)

    logging.info("Waiting for the applications to settle")
    wait_for_replication_settled(model_1, DB_APP_1, model_2, DB_APP_2)

    results = get_db_max_written_values(first_model, second_model, first_model, DB_TEST_APP_1)
    assert len(results) == 6
    assert all(results[0] == x for x in results), "Data is not consistent across units"
    assert results[0] > 1, "No data was written to the database"


def test_failover_in_main_cluster(
    first_model: str, second_model: str, substrate: Substrates
) -> None:
    """Test that async replication fails over correctly."""
    model_1 = Juju(model=first_model)
    model_2 = Juju(model=second_model)

    rerelate_test_app(model_1, DB_APP_1, DB_TEST_APP_1)

    # Machine units can be removed by name; K8s always removes the highest numbered pod.
    primary = None
    if substrate == Substrates.VM:
        primary = get_db_primary_unit(model_1, DB_APP_1)
        retry_if_cli_error(lambda: model_1.remove_unit(primary))
    else:
        retry_if_cli_error(lambda: model_1.remove_unit(DB_APP_1, num_units=1))
    retry_if_cli_error(
        lambda: model_1.wait(
            ready=wait_for_apps_status(jubilant.all_active, DB_APP_1), timeout=10 * MINUTE_SECS
        )
    )
    retry_if_cli_error(
        lambda: model_2.wait(
            ready=wait_for_apps_status(jubilant.all_active, DB_APP_2), timeout=10 * MINUTE_SECS
        )
    )

    for attempt in Retrying(stop=stop_after_attempt(10), wait=wait_fixed(3), reraise=True):
        with attempt:
            results = get_db_max_written_values(
                first_model, second_model, first_model, DB_TEST_APP_1
            )
            logging.info(f"Results: {results}")

            assert len(results) == 5
            assert all(results[0] == x for x in results), "Data is not consistent across units"
            assert results[0] > 1, "No data was written to the database"

            if primary:
                assert primary != get_db_primary_unit(model_1, DB_APP_1)


def test_failover_in_standby_cluster(
    first_model: str, second_model: str, substrate: Substrates
) -> None:
    """Test that async replication fails over correctly."""
    model_1 = Juju(model=first_model)
    model_2 = Juju(model=second_model)

    rerelate_test_app(model_1, DB_APP_1, DB_TEST_APP_1)

    # Machine units can be removed by name; K8s always removes the highest numbered pod.
    standby = None
    if substrate == Substrates.VM:
        standby = get_db_standby_leader_unit(model_2, DB_APP_2)
        retry_if_cli_error(lambda: model_2.remove_unit(standby))
    else:
        retry_if_cli_error(lambda: model_2.remove_unit(DB_APP_2, num_units=1))

    # Juju can retain removed units in status after they become terminated.
    def surviving_units(status: jubilant.Status) -> list[jubilant.statustypes.UnitStatus]:
        return [
            unit
            for unit in status.apps[DB_APP_2].units.values()
            if unit.workload_status.current != "terminated"
        ]

    retry_if_cli_error(
        lambda: model_2.wait(
            ready=lambda status: len(surviving_units(status)) == 2, timeout=2 * MINUTE_SECS
        )
    )
    retry_if_cli_error(
        lambda: model_2.wait(
            ready=lambda status: (
                status.apps[DB_APP_2].app_status.current == "active"
                and len(surviving_units(status)) == 2
                and all(
                    unit.workload_status.current == "active" and unit.juju_status.current == "idle"
                    for unit in surviving_units(status)
                )
            ),
            timeout=10 * MINUTE_SECS,
        )
    )

    for attempt in Retrying(stop=stop_after_attempt(10), wait=wait_fixed(3), reraise=True):
        with attempt:
            results = get_db_max_written_values(
                first_model, second_model, first_model, DB_TEST_APP_1
            )
            logging.info(f"Results: {results}")

            assert len(results) == 4
            assert all(results[0] == x for x in results), "Data is not consistent across units"
            assert results[0] > 1, "No data was written to the database"

            if standby:
                assert standby != get_db_standby_leader_unit(model_2, DB_APP_2)


def test_scale_up(first_model: str, second_model: str) -> None:
    model_1 = Juju(model=first_model)
    model_2 = Juju(model=second_model)

    rerelate_test_app(model_1, DB_APP_1, DB_TEST_APP_1)
    retry_if_cli_error(lambda: model_1.add_unit(DB_APP_1))
    retry_if_cli_error(lambda: model_2.add_unit(DB_APP_2))

    logging.info("Waiting for the applications to settle")
    retry_if_cli_error(
        lambda: model_1.wait(
            ready=wait_for_apps_status(jubilant.all_active, DB_APP_1), timeout=20 * MINUTE_SECS
        )
    )
    retry_if_cli_error(
        lambda: model_2.wait(
            ready=wait_for_apps_status(jubilant.all_active, DB_APP_2), timeout=20 * MINUTE_SECS
        )
    )

    results = get_db_max_written_values(first_model, second_model, first_model, DB_TEST_APP_1)

    assert len(results) == 6
    assert all(results[0] == x for x in results), "Data is not consistent across units"
    assert results[0] > 1, "No data was written to the database"


def replication_role_settled(app: str, role: str) -> StatusFn:
    """Return a wait condition: app active and idle, with a unit reporting the cluster role.

    The units of a cluster that is being (re)built as a standby are all active and
    idle for a while in the middle of the process, before the database is restarted
    as a standby: a wait on the status alone passes there, and the next step then
    runs against a cluster that is not usable yet (promote-to-primary fails with
    'Cluster not initialised yet.'). The role in the unit status message ('Primary'
    or 'Standby', possibly followed by '(degraded)') is only set once the cluster
    took its role.
    """
    return lambda status: (
        wait_for_apps_status(jubilant.all_active, app)(status)
        and any(
            unit.workload_status.message.startswith(role)
            for unit in status.apps[app].units.values()
        )
    )


def wait_for_replication_settled(
    primary_model: Juju, primary_app: str, standby_model: Juju, standby_app: str
) -> None:
    """Wait until both clusters took their role in the async replication."""
    retry_if_cli_error(
        lambda: primary_model.wait(
            ready=replication_role_settled(primary_app, "Primary"), timeout=20 * MINUTE_SECS
        )
    )
    retry_if_cli_error(
        lambda: standby_model.wait(
            ready=replication_role_settled(standby_app, "Standby"), timeout=20 * MINUTE_SECS
        )
    )


def get_db_max_written_values(
    first_model: str, second_model: str, test_model: str, test_app: str
) -> list[int]:
    """Return list with max written value from all units."""
    db_name = f"{test_app.replace('-', '_')}_database"
    model_1 = Juju(model=first_model)
    model_2 = Juju(model=second_model)
    test_app_model = model_1 if test_model == first_model else model_2

    logging.info("Stopping continuous writes")
    test_app_model.run(
        unit=get_app_leader(test_app_model, test_app), action="stop-continuous-writes"
    ).raise_on_failure()

    time.sleep(5)
    results = []

    logging.info(f"Querying max value on all {DB_APP_1} units")
    for unit_name in get_app_units(model_1, DB_APP_1):
        for attempt in Retrying(
            stop=stop_after_delay(5 * MINUTE_SECS), wait=wait_fixed(10), reraise=True
        ):
            with attempt:
                unit_max_value = get_db_max_written_value(model_1, DB_APP_1, unit_name, db_name)
        results.append(unit_max_value)

    logging.info(f"Querying max value on all {DB_APP_2} units")
    for unit_name in get_app_units(model_2, DB_APP_2):
        for attempt in Retrying(
            stop=stop_after_delay(5 * MINUTE_SECS), wait=wait_fixed(10), reraise=True
        ):
            with attempt:
                unit_max_value = get_db_max_written_value(model_2, DB_APP_2, unit_name, db_name)
        results.append(unit_max_value)

    return results


def rerelate_test_app(juju: Juju, db_name: str, test_app_name: str) -> None:
    logging.info(f"Reintegrating {db_name} and {test_app_name}")
    retry_if_cli_error(lambda: juju.remove_relation(db_name, f"{test_app_name}:database"))
    retry_if_cli_error(
        lambda: juju.wait(
            ready=wait_for_apps_status(jubilant.all_blocked, test_app_name)
            and wait_for_apps_status(jubilant.all_active, db_name),
            timeout=10 * MINUTE_SECS,
        )
    )

    retry_if_cli_error(lambda: juju.integrate(f"{db_name}:database", f"{test_app_name}:database"))
    retry_if_cli_error(
        lambda: juju.wait(
            ready=wait_for_apps_status(jubilant.all_active, test_app_name, db_name),
            timeout=10 * MINUTE_SECS,
        )
    )

    logging.info("Clearing continuous writes")
    application_unit = get_app_leader(juju, test_app_name)
    retry_if_cli_error(
        lambda: juju.run(
            unit=application_unit, action="clear-continuous-writes", wait=120
        ).raise_on_failure()
    )

    logging.info("Starting continuous writes")
    for attempt in Retrying(stop=stop_after_attempt(10), reraise=True):
        with attempt:
            result = retry_if_cli_error(
                lambda: juju.run(unit=application_unit, action="start-continuous-writes")
            )
            result.raise_on_failure()

            assert result.results["result"] == "True"
