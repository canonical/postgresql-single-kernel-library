# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.

"""Config Manager.

Responsible for managing the configuration of the PostgreSQL instance.
"""

import importlib.resources
import json
import logging
import pathlib
from collections.abc import Callable
from functools import cached_property
from hashlib import shake_128
from typing import TYPE_CHECKING, Any, cast

import charm_refresh
import psycopg2
from data_platform_helpers.advanced_statuses import StatusObject
from data_platform_helpers.advanced_statuses.types import Scope as AdvancedStatusesScope
from jinja2 import Template
from ops.model import (
    ActiveStatus,
    BlockedStatus,
    MaintenanceStatus,
    Relation,
    StatusBase,
    WaitingStatus,
)
from tenacity import RetryError, Retrying, stop_after_attempt, stop_after_delay, wait_fixed

from single_kernel_postgresql.compat.postgresql import PostgreSQLUndefinedHostError
from single_kernel_postgresql.config.enums import Substrates
from single_kernel_postgresql.config.exceptions import (
    PostgreSQLBaseError,
    PostgreSQLCannotConnectError,
)
from single_kernel_postgresql.config.literals import (
    CONFIGURATION_ERROR_MESSAGE,
    EXTENSION_OBJECT_MESSAGE,
    EXTENSIONS_CHANGE_FAILED_MESSAGE,
    EXTENSIONS_DEPENDENCY_MESSAGE,
    PG_CRON_DATABASE,
    PGBACKREST_CONF_FILE,
    PLUGIN_OVERRIDES,
    POSTGRESQL_SNAP_NAME,
    POSTGRESQL_STORAGE_PERMISSIONS,
    REPLICATION_USER,
    REWIND_USER,
    SHARED_PRELOAD_LIBRARIES,
    SPI_MODULE,
    USER,
)
from single_kernel_postgresql.config.statuses import GeneralStatuses
from single_kernel_postgresql.core.state import CharmState
from single_kernel_postgresql.managers.base import BaseManager
from single_kernel_postgresql.managers.patroni import PatroniManager
from single_kernel_postgresql.managers.tls import TLSManager
from single_kernel_postgresql.utils import _change_owner, render_file
from single_kernel_postgresql.utils.postgresql import (
    ACCESS_GROUPS,
    REQUIRED_PLUGINS,
    PostgreSQLEnableDisableExtensionError,
)
from single_kernel_postgresql.utils.postgresql import (
    PostgreSQL as PostgreSQLClient,
)
from single_kernel_postgresql.workload.base import BaseWorkload, ResourceProvider

if TYPE_CHECKING:
    # Import-time only: the VM workload pulls the snap charm lib, which K8s does not ship.
    from single_kernel_postgresql.events.ldap import LDAP
    from single_kernel_postgresql.managers.database import DatabaseManager
    from single_kernel_postgresql.workload.vm import VMWorkload

logger = logging.getLogger(__name__)

# Per-unit peer-databag flag: the durable invalid-config signal behind the
# collect replay (see ConfigManager.get_statuses).
CONFIGURATION_ERROR_KEY = "configuration-error"


def _snap_provided_libraries() -> set[str]:
    """Libraries shipped by the currently installed PostgreSQL snap."""
    return {
        path.stem
        for path in pathlib.Path(f"/snap/{POSTGRESQL_SNAP_NAME}/current/usr/lib/postgresql").glob(
            "*/lib/*.so"
        )
    }


class ConfigManager(BaseManager):
    """PostgreSQL Config Manager.

    This manager is responsible for handling configuration operations.
    """

    def __init__(
        self,
        state: CharmState,
        workload: BaseWorkload,
        tls_manager: TLSManager,
        patroni_manager: PatroniManager,
        database_manager: "DatabaseManager",
        ldap_handler: "LDAP",
        resource_provider: Callable[[], ResourceProvider],
        request_restart: Callable[[], None],
        restart_services: Callable[[], None],
        set_unit_status: Callable[[StatusBase], None],
        primary_endpoint: Callable[[], str | None],
        logical_replication_slots: Callable[[], dict[str, str]] | None = None,
    ):
        super().__init__(state, workload, "config_manager")
        self.tls_manager = tls_manager
        self.patroni_manager = patroni_manager
        self.ldap_handler = ldap_handler
        self.database_manager = database_manager
        # Resolved on use, not at construction: the K8s manager that provides it is built
        # after this manager in the charm's __init__.
        self.resource_provider = resource_provider
        # Charm-side bridges: the substrate-tangled restart trigger and the monitoring/ldap
        # service restarts stay in the charm until their own migration phases.
        self.request_restart = request_restart
        self.restart_services = restart_services
        # Patroni-resolved primary endpoint (None when unreachable); the state's
        # k8s-service form is never falsy on VM and cannot gate VM flows.
        self.primary_endpoint = primary_endpoint
        # Unit-status bridge: the config-driven flows juggle unit statuses
        # (the extensions blocked/waiting dance) through the charm's seam.
        self.set_unit_status = set_unit_status
        # Publishes the managed logical replication slots for the Patroni render and API
        # sync; the callable is wired from the logical replication manager at the
        # composition root and defaults to an empty mapping when absent.
        self.logical_replication_slots = logical_replication_slots or (lambda: {})
        # Signature of the last Patroni render this unit applied: identical peer-changed
        # payloads would otherwise re-render + reload Patroni on every hook run.
        self._last_applied_render: str | None = None

    @staticmethod
    def _dict_to_hba_string(_dict: dict[str, Any]) -> str:
        """Transform a dictionary into a Host Based Authentication valid string."""
        for key, value in _dict.items():
            if isinstance(value, bool):
                _dict[key] = int(value)
            if isinstance(value, str):
                _dict[key] = f'"{value}"'

        return " ".join(f"{key}={value}" for key, value in _dict.items())

    def configure_patroni_on_unit(self):
        """Configure Patroni (configuration files and service) on the unit."""
        # Create the versioned data directory before taking ownership: the parent
        # storage mount exists, but the versioned path itself is only created here.
        self.workload.mkdir(
            self.workload.paths.data,
            mode=POSTGRESQL_STORAGE_PERMISSIONS,
            parents=True,
            exist_ok=True,
        )
        _change_owner(self.state.substrate, str(self.workload.paths.data))

        # Create empty base config
        self.workload.write_text("", self.workload.paths.postgresql_conf)

    def _calculate_max_worker_processes(self, cpu_cores: int) -> str | None:
        """Calculate cpu_max_worker_processes configuration value."""
        if self.state.config.cpu_max_worker_processes == "auto":
            # auto = minimum(8, 2 * vCores)
            return str(min(8, 2 * cpu_cores))
        elif self.state.config.cpu_max_worker_processes is not None:
            value = self.state.config.cpu_max_worker_processes
            cap = 10 * cpu_cores
            if value > cap:
                raise ValueError(
                    f"cpu-max-worker-processes value {value} exceeds maximum allowed "
                    f"of {cap} (10 * vCores). Please set a value <= {cap}."
                )
            return str(value)
        return None

    def _validate_worker_config_value(self, param_name: str, value: int, cpu_cores: int) -> str:
        """Shared validation logic for worker process parameters.

        Args:
            param_name: the configuration parameter name (for error messages).
            value: the integer value to validate.
            cpu_cores: the number of available CPU cores.

        Returns:
            String representation of the validated value.

        Raises:
            ValueError: if value exceeds 10 * vCores.
        """
        cap = 10 * cpu_cores
        if value > cap:
            raise ValueError(
                f"{param_name} value {value} exceeds maximum allowed "
                f"of {cap} (10 * vCores). Please set a value <= {cap}."
            )
        return str(value)

    def _calculate_max_parallel_workers(self, base_max_workers: int, cpu_cores: int) -> str | None:
        """Calculate cpu_max_parallel_workers configuration value."""
        if self.state.config.cpu_max_parallel_workers == "auto":
            return str(base_max_workers)
        elif self.state.config.cpu_max_parallel_workers is not None:
            validated_value_str = self._validate_worker_config_value(
                "cpu-max-parallel-workers", self.state.config.cpu_max_parallel_workers, cpu_cores
            )
            # Apply the min constraint with base_max_workers
            return str(min(int(validated_value_str), base_max_workers))
        return None

    def _calculate_max_parallel_maintenance_workers(
        self, base_max_workers: int, cpu_cores: int
    ) -> str | None:
        """Calculate cpu_max_parallel_maintenance_workers configuration value."""
        if self.state.config.cpu_max_parallel_maintenance_workers == "auto":
            return str(base_max_workers)
        elif self.state.config.cpu_max_parallel_maintenance_workers is not None:
            return self._validate_worker_config_value(
                "cpu-max-parallel-maintenance-workers",
                self.state.config.cpu_max_parallel_maintenance_workers,
                cpu_cores,
            )
        return None

    def _calculate_max_logical_replication_workers(
        self, base_max_workers: int, cpu_cores: int
    ) -> str | None:
        """Calculate cpu_max_logical_replication_workers configuration value."""
        if self.state.config.cpu_max_logical_replication_workers == "auto":
            return str(base_max_workers)
        elif self.state.config.cpu_max_logical_replication_workers is not None:
            return self._validate_worker_config_value(
                "cpu-max-logical-replication-workers",
                self.state.config.cpu_max_logical_replication_workers,
                cpu_cores,
            )
        return None

    def _calculate_max_sync_workers_per_subscription(
        self, base_max_workers: int, cpu_cores: int
    ) -> str | None:
        """Calculate cpu_max_sync_workers_per_subscription configuration value."""
        if self.state.config.cpu_max_sync_workers_per_subscription == "auto":
            return str(base_max_workers)
        elif self.state.config.cpu_max_sync_workers_per_subscription is not None:
            return self._validate_worker_config_value(
                "cpu-max-sync-workers-per-subscription",
                self.state.config.cpu_max_sync_workers_per_subscription,
                cpu_cores,
            )
        return None

    def _calculate_max_parallel_apply_workers_per_subscription(
        self, base_max_workers: int, cpu_cores: int
    ) -> str | None:
        """Calculate cpu_max_parallel_apply_workers_per_subscription configuration value."""
        if self.state.config.cpu_max_parallel_apply_workers_per_subscription == "auto":
            return str(base_max_workers)
        elif self.state.config.cpu_max_parallel_apply_workers_per_subscription is not None:
            return self._validate_worker_config_value(
                "cpu-max-parallel-apply-workers-per-subscription",
                self.state.config.cpu_max_parallel_apply_workers_per_subscription,
                cpu_cores,
            )
        return None

    def _calculate_worker_process_config(self, cpu_cores: int) -> dict[str, str]:
        """Calculate worker process configuration values.

        Handles 'auto' values and capping logic for worker process parameters.
        Returns a dictionary with the calculated values ready for PostgreSQL.
        """
        result: dict[str, str] = {}

        # Calculate cpu_max_worker_processes (baseline for other worker configs)
        cpu_max_worker_processes_value = self._calculate_max_worker_processes(cpu_cores)
        if cpu_max_worker_processes_value is not None:
            result["max_worker_processes"] = cpu_max_worker_processes_value

        # Get the effective cpu_max_worker_processes for dependent configs
        # Use the calculated value, or fall back to PostgreSQL default (8)
        base_max_workers = int(result.get("max_worker_processes", "8"))

        # Calculate other worker parameters
        cpu_max_parallel_workers_value = self._calculate_max_parallel_workers(
            base_max_workers, cpu_cores
        )
        if cpu_max_parallel_workers_value is not None:
            result["max_parallel_workers"] = cpu_max_parallel_workers_value

        cpu_max_parallel_maintenance_workers_value = (
            self._calculate_max_parallel_maintenance_workers(base_max_workers, cpu_cores)
        )
        if cpu_max_parallel_maintenance_workers_value is not None:
            result["max_parallel_maintenance_workers"] = cpu_max_parallel_maintenance_workers_value

        cpu_max_logical_replication_workers_value = (
            self._calculate_max_logical_replication_workers(base_max_workers, cpu_cores)
        )
        if cpu_max_logical_replication_workers_value is not None:
            result["max_logical_replication_workers"] = cpu_max_logical_replication_workers_value

        cpu_max_sync_workers_per_subscription_value = (
            self._calculate_max_sync_workers_per_subscription(base_max_workers, cpu_cores)
        )
        if cpu_max_sync_workers_per_subscription_value is not None:
            result["max_sync_workers_per_subscription"] = (
                cpu_max_sync_workers_per_subscription_value
            )

        cpu_max_parallel_apply_workers_per_subscription_value = (
            self._calculate_max_parallel_apply_workers_per_subscription(
                base_max_workers, cpu_cores
            )
        )
        if cpu_max_parallel_apply_workers_per_subscription_value is not None:
            result["max_parallel_apply_workers_per_subscription"] = (
                cpu_max_parallel_apply_workers_per_subscription_value
            )

        return result

    def _build_postgresql_parameters(
        self, postgresql_client: PostgreSQLClient, cpu_cores: int, available_memory: int
    ) -> dict[str, str] | None:
        """Build PostgreSQL configuration parameters.

        Returns:
            Dictionary of PostgreSQL parameters or None if base parameters couldn't be built.
        """
        limit_memory = None
        if self.state.config.profile_limit_memory:
            limit_memory = self.state.config.profile_limit_memory * 10**6

        # Build PostgreSQL parameters.
        pg_parameters = postgresql_client.build_postgresql_parameters(
            self.state.config.model_dump(exclude_none=True), available_memory, limit_memory
        )

        # Calculate and merge worker process configurations
        worker_configs = self._calculate_worker_process_config(cpu_cores)

        # Add cpu_wal_compression configuration (separate from worker processes)
        if self.state.config.cpu_wal_compression is not None:
            cpu_wal_compression = "on" if self.state.config.cpu_wal_compression else "off"
        else:
            # Use config.yaml default when unset (default: true)
            cpu_wal_compression = "on"

        if pg_parameters is not None:
            pg_parameters.update(worker_configs)
            pg_parameters["wal_compression"] = cpu_wal_compression
        else:
            pg_parameters = dict(worker_configs)
            pg_parameters["wal_compression"] = cpu_wal_compression

        return pg_parameters

    @property
    def is_tls_enabled(self) -> bool:
        """Return whether client TLS is enabled and the files are serveable.

        Issued certs reach the relation databag before the push writes them to the
        workload, so the on-disk check is what stops a render turning ssl on against
        files that are not there yet.
        """
        return all(self.tls_manager.get_client_tls_files()) and (
            self.tls_manager.client_tls_files_on_disk()
        )

    def _client_relation_endpoint_inputs(self) -> dict:
        """Gather the DatabaseManager.update_endpoints inputs this caller must supply.

        The Patroni cluster-status query is a live REST call: gather it only where
        update_endpoints would use it — on the leader (it returns early otherwise) and
        on VM (K8s endpoints come from the Services state). The raw TLS files are
        passed as-is: the endpoint publish uses the databag-only view, not this
        manager's on-disk-augmented is_tls_enabled.
        """
        return {
            "online_members": (
                self.patroni_manager.online_cluster_members()
                if self.state.peer.is_app_leader and self.state.substrate == Substrates.VM
                else None
            ),
            "client_tls_files": self.tls_manager.get_client_tls_files(),
        }

    @cached_property
    def generate_config_hash(self) -> str:
        """Generate current configuration hash."""
        return shake_128(str(self.state.config.model_dump()).encode()).hexdigest(16)

    def _can_connect_to_postgresql(self, postgresql_client: PostgreSQLClient) -> bool:
        if self.state.substrate == Substrates.VM and (
            not postgresql_client.password or not postgresql_client.current_host
        ):
            return False
        try:
            for attempt in Retrying(stop=stop_after_delay(10), wait=wait_fixed(3)):
                with attempt:
                    if not postgresql_client.get_postgresql_timezones():
                        logger.debug("Cannot connect to database (CannotConnectError)")
                        raise PostgreSQLCannotConnectError
        except RetryError:
            logger.debug("Cannot connect to database (RetryError)")
            return False
        return True

    def is_restart_pending(self, postgresql_client: PostgreSQLClient) -> bool:
        """Query pg_settings for pending restart."""
        connection = None
        try:
            with (
                postgresql_client._connect_to_database(
                    database_host=postgresql_client.current_host
                ) as connection,
                connection.cursor() as cursor,
            ):
                cursor.execute("SELECT COUNT(*) FROM pg_settings WHERE pending_restart=True;")
                result = cursor.fetchone()
                if result is not None:
                    return result[0] > 0
                else:
                    return False
        except psycopg2.OperationalError:
            logger.warning("Failed to connect to PostgreSQL.")
            return False
        except psycopg2.Error as e:
            logger.error(f"Failed to check if restart is pending: {e}")
            return False
        finally:
            if connection:
                connection.close()

    def calculate_max_connections(self, cpu_cores: int) -> int:
        """Calculates the max connections for the deployment."""
        return (
            self.state.config.experimental_max_connections
            if self.state.config.experimental_max_connections
            else max(4 * cpu_cores, 100)
        )

    def apply_api_config(
        self,
        cpu_cores: int,
        async_primary_cluster_endpoint: str | None = None,
    ) -> bool:
        """Update the parameters controlled by Patroni via its API."""
        # Use config value if set, calculate otherwise
        cfg_patch: dict[str, int | str | None] = {
            "max_connections": self.calculate_max_connections(cpu_cores),
            "max_prepared_transactions": self.state.config.memory_max_prepared_transactions,
            "max_replication_slots": 25,
            "max_wal_senders": 25,
            "shared_buffers": self.state.config.memory_shared_buffers,
            "wal_keep_size": self.state.config.durability_wal_keep_size,
        }

        # Add restart-required worker process parameters via Patroni API
        worker_configs = self._calculate_worker_process_config(cpu_cores)
        if "max_worker_processes" in worker_configs:
            cfg_patch["max_worker_processes"] = worker_configs["max_worker_processes"]
        if "max_logical_replication_workers" in worker_configs:
            cfg_patch["max_logical_replication_workers"] = worker_configs[
                "max_logical_replication_workers"
            ]

        base_patch = {
            **self.state.synchronous_configuration,
            "maximum_lag_on_failover": self.state.config.durability_maximum_lag_on_failover,
        }
        if async_primary_cluster_endpoint:
            base_patch["standby_cluster"] = {"host": async_primary_cluster_endpoint}
        try:
            self.patroni_manager.bulk_update_parameters_controller_by_patroni(
                cfg_patch, base_patch
            )
        except RetryError:
            return False
        return True

    def handle_restart_need(
        self, postgresql_client: PostgreSQLClient, config_changed: bool
    ) -> None:
        """Handle PostgreSQL restart need based on the TLS configuration and configuration changes."""
        if self._can_connect_to_postgresql(postgresql_client):
            # check_current_host is a VM-only precision in the live TLS probe.
            check_current_host = (
                {"check_current_host": True} if (self.state.substrate == Substrates.VM) else {}
            )
            restart_postgresql = self.is_tls_enabled != postgresql_client.is_tls_enabled(
                **check_current_host
            )
        else:
            restart_postgresql = False

        try:
            self.patroni_manager.reload_patroni_configuration()
        except Exception as e:
            logger.error(f"Reload patroni call failed! error: {e!s}")

        if config_changed and not restart_postgresql:
            # Wait for some more time than the Patroni's loop_wait default value (10 seconds),
            # which tells how much time Patroni will wait before checking the configuration
            # file again to reload it.
            try:
                for attempt in Retrying(stop=stop_after_attempt(5), wait=wait_fixed(3)):
                    with attempt:
                        restart_postgresql = restart_postgresql or self.is_restart_pending(
                            postgresql_client
                        )
                        if not restart_postgresql:
                            raise Exception
            except RetryError:
                # Ignore the error, as it happens only to indicate that the configuration has not changed.
                pass

        self.state.peer.tls = self.is_tls_enabled
        self.database_manager.update_endpoints(**self._client_relation_endpoint_inputs())

        # Restart PostgreSQL if TLS configuration has changed
        # (so the both old and new connections use the configuration).
        if restart_postgresql:
            logger.info("PostgreSQL restart required")
            self.request_restart()

    def _member_started_gate(self, postgresql_client: PostgreSQLClient) -> bool | None:
        """Early-exit verdict when Patroni has not started yet, or None to continue."""
        if self.patroni_manager.member_started:
            return None
        if self.is_tls_enabled:
            logger.debug("Early exit update_config: patroni not responding but TLS is enabled.")
            self.handle_restart_need(postgresql_client, True)
            return True
        logger.debug("Early exit update_config: Patroni not started yet")
        return False

    def update_config(
        self,
        postgresql_client: PostgreSQLClient,
        is_creating_backup: bool = False,
        # TODO add rel handler
        relations_user_databases_map: dict[str, Any] | None = None,
        # TODO add rel handler
        async_primary_cluster_endpoint: str | None = None,
        async_partner_addresses: list[str] | None = None,
        async_standby_endpoints: list[str] | None = None,
        # TODO add rel handler
        watcher_raft_address: str | None = None,
        no_peers: bool = False,
        *,
        refresh: charm_refresh.Machines | charm_refresh.Kubernetes | None = None,
    ) -> bool:
        """Updates Patroni config file based on the existence of the TLS files.

        Raises:
            DeployedWithoutTrustError: on K8s when the app lacks cluster trust; the caller
                is expected to catch this.
        """
        # Snapshot resources once so parameter-building and the API patch agree. On K8s
        # these are lightkube reads; re-fetching per callee doubled the API calls and
        # could disagree mid-scaling.
        cpu_cores, available_memory = self.resource_provider().get_available_resources()

        # Build PostgreSQL parameters
        pg_parameters = self._build_postgresql_parameters(
            postgresql_client, cpu_cores, available_memory
        )

        replication_slots = self.logical_replication_slots()

        # The embedding charm supplies relations_user_databases_map on every
        # render (the relation-user pg_hba rules stay charm-side until their
        # migration phase); the library default keeps the render working.
        relations_user_databases_map = relations_user_databases_map or {}

        max_connections = self.calculate_max_connections(cpu_cores)

        # Update and reload configuration based on TLS files availability.
        logger.info("Updating Patroni config file")
        logger.debug(f"Calling render_patroni_yml_file with parameters = {pg_parameters}")
        rendered = self.render_patroni_yml_file(
            connectivity=self.state.peer.is_connectivity_enabled,
            is_creating_backup=is_creating_backup,
            enable_ldap=self.state.application.is_ldap_enabled,
            enable_tls=self.is_tls_enabled,
            backup_id=self.state.application.data.get("restoring-backup"),
            pitr_target=self.state.application.data.get("restore-to-time"),
            restore_timeline=self.state.application.data.get("restore-timeline"),
            restore_to_latest=self.state.application.data.get("restore-to-time", None) == "latest",
            stanza=self.state.application.data.get("stanza", self.state.peer.data.get("stanza")),
            restore_stanza=self.state.application.data.get("restore-stanza"),
            parameters=pg_parameters,
            user_databases_map=relations_user_databases_map,
            slots=replication_slots,
            ldap_parameters=self.ldap_handler.get_ldap_parameters(),
            async_primary_cluster_endpoint=async_primary_cluster_endpoint,
            async_partner_addresses=async_partner_addresses,
            async_standby_endpoints=async_standby_endpoints,
            watcher_raft_address=watcher_raft_address,
            no_peers=no_peers,
            max_connections=max_connections,
        )
        if no_peers:
            return True

        if not self.workload.is_patroni_running():
            # If Patroni/PostgreSQL has not started yet and TLS relations was initialised,
            # then mark TLS as enabled. This commonly happens when the charm is deployed
            # in a bundle together with the TLS certificates operator. This flag is used to
            # know when to call the Patroni API using HTTP or HTTPS.
            self.state.peer.tls = self.is_tls_enabled
            self.database_manager.update_endpoints(**self._client_relation_endpoint_inputs())
            logger.debug("Early exit update_config: Workload not started yet")
            return True

        if (verdict := self._member_started_gate(postgresql_client)) is not None:
            return verdict

        # Identical rendered parameters → nothing to apply: skip the Patroni API
        # patch, the reload and the service restarts (trunk re-does them every time).
        if not rendered:
            logger.debug("Early exit update_config: Patroni config unchanged")
            return True

        # Try to connect. Patroni's REST API patch (below) doesn't need the PG-client
        # connection, so this standalone gate is VM-only; K8s proceeds straight to it.
        if self.state.substrate == Substrates.VM and not self._can_connect_to_postgresql(
            postgresql_client
        ):
            logger.warning("Early exit update_config: Cannot connect to Postgresql")
            return False

        if not self.apply_api_config(cpu_cores, async_primary_cluster_endpoint):
            logger.warning("Early exit update_config: Unable to patch Patroni API")
            return False

        if not self.patroni_manager.ensure_slots_controller_by_patroni(replication_slots):
            logger.warning(
                "Failed to sync replication slots with Patroni — will retry on next config update"
            )

        self.handle_restart_need(
            postgresql_client, self.state.peer.config_hash != self.generate_config_hash
        )

        # TODO handle case of scale up while refresh in progress & `refresh` is None
        if (
            self.state.substrate == Substrates.VM
            and refresh is not None
            and cast("VMWorkload", self.workload).get_snap_revision()
            != cast("charm_refresh.Machines", refresh).pinned_snap_revision
        ):
            logger.debug("Early exit: snap was not refreshed to the right version yet")
            return True

        self.restart_services()

        user_hash = self.database_manager.user_hash
        self.state.peer.user_hash = user_hash
        self.state.peer.config_hash = self.generate_config_hash
        if self.state.peer.is_app_leader:
            self.state.application.user_hash = user_hash
        return True

    def render_patroni_yml_file(
        self,
        connectivity: bool = False,
        is_creating_backup: bool = False,
        enable_ldap: bool = False,
        enable_tls: bool = False,
        is_no_sync_member: bool = False,
        stanza: str | None = None,
        restore_stanza: str | None = None,
        disable_pgbackrest_archiving: bool = False,
        backup_id: str | None = None,
        pitr_target: str | None = None,
        restore_timeline: str | None = None,
        restore_to_latest: bool = False,
        parameters: dict[str, str] | None = None,
        no_peers: bool = False,
        user_databases_map: dict[str, str] | None = None,
        slots: dict[str, str] | None = None,
        # LDAP rel
        ldap_parameters: dict[str, Any] | None = None,
        # Async rel
        async_primary_cluster_endpoint: str | None = None,
        async_partner_addresses: list[str] | None = None,
        async_standby_endpoints: list[str] | None = None,
        # VM watcher rel
        watcher_raft_address: str | None = None,
        max_connections: int = 100,
    ) -> bool:
        """Render the Patroni configuration file.

        Args:
            connectivity: whether to allow external connections to the database.
            is_creating_backup: whether this unit is creating a backup.
            enable_ldap: whether to enable LDAP authentication.
            enable_tls: whether to enable client TLS.
            is_no_sync_member: whether this member shouldn't be a synchronous standby
                (when it's a replica). K8s only.
            stanza: name of the stanza created by pgBackRest.
            restore_stanza: name of the stanza used when restoring a backup.
            disable_pgbackrest_archiving: whether to force disable pgBackRest WAL archiving.
            backup_id: id of the backup that is being restored.
            pitr_target: point-in-time-recovery target for the restore.
            restore_timeline: timeline to restore from.
            restore_to_latest: restore all the WAL transaction logs from the stanza.
            parameters: PostgreSQL parameters to be added to the postgresql.conf file.
            no_peers: Don't include peers.
            user_databases_map: map of databases to be accessible by each user.
            slots: replication slots (keys) with assigned database name (values).
            ldap_parameters: LDAP configuration.
            async_primary_cluster_endpoint: Primary async cluster endpoint.
            async_standby_endpoints: Primary async cluster endpoint.
            async_partner_addresses: Primary async cluster endpoint.
            watcher_raft_address: IP address of a related Raft watcher.
            max_connections: Calculated max connections.

        Returns:
            Whether the configuration was (re-)rendered to disk.
        """
        slots = slots or {}
        ldap_parameters = ldap_parameters or {}
        async_partner_addresses = async_partner_addresses or []
        async_standby_endpoints = async_standby_endpoints or []
        if not self._are_passwords_set:
            logger.warning("Passwords are not yet generated by the leader")
            return False

        # Load the template shipped as package data, not relative to the CWD.
        template_source = (
            importlib.resources
            .files("single_kernel_postgresql.templates")
            .joinpath("patroni.yml.j2")
            .read_text()
        )
        template = Template(template_source)

        confs = {
            "substrate": self.state.substrate,
            "connectivity": connectivity,
            "enable_ldap": enable_ldap,
            "enable_tls": enable_tls,
            "member_name": self.state.peer.member_name,
            "superuser": USER,
            "superuser_password": self.state.application.user_password,
            "rewind_user": REWIND_USER,
            "rewind_password": self.state.application.rewind_password,
            "replication_password": self.state.application.replication_password,
            "enable_pgbackrest_archiving": stanza is not None
            and disable_pgbackrest_archiving is False,
            "stanza": stanza,
            "restore_stanza": restore_stanza,
            "restoring_backup": backup_id is not None or pitr_target is not None,
            "backup_id": backup_id,
            "pitr_target": pitr_target if not restore_to_latest else None,
            "restore_timeline": restore_timeline,
            "restore_to_latest": restore_to_latest,
            "is_creating_backup": is_creating_backup,
            "version": self.workload.get_postgresql_version().split(".")[0],
            "synchronous_node_count": self.state.synchronous_node_count,
            "maximum_lag_on_failover": self.state.config.durability_maximum_lag_on_failover,
            "pg_parameters": parameters,
            "pg_cron_database": PG_CRON_DATABASE,
            "primary_cluster_endpoint": async_primary_cluster_endpoint,
            "ldap_parameters": self._dict_to_hba_string(ldap_parameters),
            "patroni_password": self.state.application.patroni_password,
            "user_databases_map": user_databases_map,
            "slots": slots,
            "instance_password_encryption": self.state.config.instance_password_encryption,
            "extra_replication_endpoints": async_standby_endpoints,
            "max_connections": max_connections,
        }
        if self.state.substrate == Substrates.VM:
            # The installed snap may predate a library the charm pins (e.g.
            # pg_cron); only preload what the snap actually ships.
            snap_libraries = _snap_provided_libraries()
            confs.update({
                "conf_path": str(self.workload.paths.patroni_conf),
                "log_path": str(self.workload.paths.patroni_logs),
                "postgresql_log_path": str(self.workload.paths.logs),
                "data_path": str(self.workload.paths.data),
                "wal_dir": str(self.workload.paths.wal),
                "partner_addrs": async_partner_addresses if not no_peers else [],
                "peers_ips": sorted(self.state.endpoints) if not no_peers else [],
                "pgbackrest_configuration_file": f"--config={self.workload.paths.pgbackrest_conf / PGBACKREST_CONF_FILE}",
                "scope": self.state.application.cluster_name,
                "self_ip": self.state.unit_ip,
                "listen_ips": self.state.listen_ips,
                "raft_password": self.state.application.raft_password,
                "watcher": watcher_raft_address,
                "watcher_addr": watcher_raft_address.rsplit(":", 1)[0]
                if watcher_raft_address
                else None,
                "pg_cron_available": "pg_cron" in snap_libraries,
                "shared_preload_libraries": ",".join(
                    library for library in SHARED_PRELOAD_LIBRARIES if library in snap_libraries
                ),
            })
            perms = 0o600
        else:
            confs.update({
                "endpoint": self.state.endpoint,
                "endpoints": list(self.state.endpoints),
                "is_no_sync_member": is_no_sync_member,
                "namespace": self.state.model_name,
                "storage_path": str(self.workload.paths.patroni_conf),
                "logs_storage_path": str(self.workload.paths.logs),
                "pgdata_path": str(self.workload.paths.data),
                "restoring_backup": backup_id is not None or pitr_target is not None,
                "pg_cron_available": True,
                "shared_preload_libraries": ",".join(SHARED_PRELOAD_LIBRARIES),
            })
            perms = 0o644
        # Skip the render (and the caller's Patroni reload) when nothing changed:
        # peer-changed fires with identical parameters far more often than not.
        signature = json.dumps(confs, default=repr, sort_keys=True)
        if signature == self._last_applied_render:
            logger.debug("Early exit render_patroni_yml_file: config unchanged")
            return False
        rendered = template.render(**confs)
        render_file(
            self.state.substrate,
            str(self.workload.paths.patroni_config),
            rendered,
            perms,
        )
        self._last_applied_render = signature
        return True

    @property
    def is_blocked(self) -> bool:
        """Whether the unit is in a blocked state (port of the charm's is_blocked)."""
        return isinstance(self.state.peer.unit.status, BlockedStatus)

    def _restore_unit_status(self, status: StatusBase) -> None:
        """Restore a previously cached unit status (port of the charm's helper).

        The status getter can return statuses that the setter rejects (e.g. an
        "error" status left over from a previously failed hook). Skip restoring
        any status juju does not allow us to set, to avoid an InvalidStatusError
        that would deadlock the unit.
        """
        if isinstance(status, ActiveStatus | BlockedStatus | MaintenanceStatus | WaitingStatus):
            self.set_unit_status(status)

    def get_plugins(self) -> list[str]:
        """Return the list of enabled plugins (port of the charm's get_plugins)."""
        plugins = [
            "_".join(plugin.split("_")[1:-1])
            for plugin in self.state.config.plugin_keys()
            if self.state.config[plugin]
        ]
        plugins = [PLUGIN_OVERRIDES.get(plugin, plugin) for plugin in plugins]
        if "spi" in plugins:
            plugins.remove("spi")
            for ext in SPI_MODULE:
                plugins.append(ext)
        return plugins

    def reconcile_extensions(
        self, postgresql_client: PostgreSQLClient, database: str | None = None
    ) -> None:
        """Enable/disable PostgreSQL extensions set through config options.

        Port of the charm's ``enable_disable_extensions`` (renamed here so it
        does not shadow the client's SQL executor of the same name).
        """
        if self.patroni_manager.get_primary() is None:
            logger.debug("Early exit reconcile_extensions: standby cluster")
            return
        original_status = self.state.peer.unit.status
        extensions: dict[str, bool] = {}
        # Collect extensions.
        for plugin in self.state.config.plugin_keys():
            enable = self.state.config[plugin]
            extension = "_".join(plugin.split("_")[1:-1])
            if extension == "spi":
                for ext in SPI_MODULE:
                    extensions[ext] = enable
                continue
            extension = PLUGIN_OVERRIDES.get(extension, extension)
            if self._check_extension_dependencies(extension, enable):
                self.block_on_configuration_error(EXTENSIONS_DEPENDENCY_MESSAGE)
                self.set_unit_status(BlockedStatus(EXTENSIONS_DEPENDENCY_MESSAGE))
                return
            extensions[extension] = enable
        if (
            self.is_blocked
            and self.state.peer.unit.status.message == EXTENSIONS_DEPENDENCY_MESSAGE
        ):
            self.clear_configuration_error()
            self.set_unit_status(ActiveStatus())
            original_status = self.state.peer.unit.status
        self.set_unit_status(WaitingStatus("Updating extensions"))
        if not self._apply_extension_changes(postgresql_client, extensions, database):
            return
        if original_status.message in (EXTENSION_OBJECT_MESSAGE, EXTENSIONS_CHANGE_FAILED_MESSAGE):
            self.clear_configuration_error()
            self.set_unit_status(ActiveStatus())
            return
        self._restore_unit_status(original_status)

    def _apply_extension_changes(
        self,
        postgresql_client: PostgreSQLClient,
        extensions: dict[str, bool],
        database: str | None,
    ) -> bool:
        """Run the extension changes; return False when the unit got blocked."""
        try:
            postgresql_client.enable_disable_extensions(extensions, database)
        except psycopg2.errors.DependentObjectsStillExist as e:  # ty: ignore[possibly-missing-submodule]
            logger.error(
                "Failed to disable plugin: %s\n"
                "Was the plugin enabled manually? If so, update charm config with "
                "`juju config postgresql plugin-<plugin_name>-enable=True`",
                str(e),
            )
            self.block_on_configuration_error(EXTENSION_OBJECT_MESSAGE)
            self.set_unit_status(BlockedStatus(EXTENSION_OBJECT_MESSAGE))
            return False
        except (PostgreSQLEnableDisableExtensionError, PostgreSQLUndefinedHostError) as e:
            logger.exception("failed to change plugins: %s", str(e))
            if failed := getattr(e, "extensions", None):
                self._block_on_failed_extensions(failed)
                return False
        return True

    def _block_on_failed_extensions(self, failed: list[str]) -> None:
        """Block when PostgreSQL refused to enable/disable specific plugins.

        Surfaces the failure instead of returning to active with the config
        silently unapplied.
        """
        logger.error(
            "Could not enable/disable plugin(s): %s. Revert the related "
            "`plugin-<plugin_name>-enable` config option(s) to unblock.",
            ", ".join(failed),
        )
        self.block_on_configuration_error(EXTENSIONS_CHANGE_FAILED_MESSAGE)
        self.set_unit_status(BlockedStatus(EXTENSIONS_CHANGE_FAILED_MESSAGE))

    def _check_extension_dependencies(self, extension: str, enable: bool) -> bool:
        """Whether enabling the extension needs other plugins enabled first (port)."""
        skip = False
        if enable and extension in REQUIRED_PLUGINS:
            for ext in REQUIRED_PLUGINS[extension]:
                if not self.state.config[f"plugin_{ext}_enable"]:
                    skip = True
                    logger.exception(
                        "cannot enable %s, extension required %s to be enabled before",
                        extension,
                        ext,
                    )
        return skip

    def validate_config_options(self, postgresql_client: PostgreSQLClient) -> None:
        """Validate config options that need access to the database (port)."""
        if (
            self.state.config.instance_default_text_search_config
            not in postgresql_client.get_postgresql_text_search_configs()
        ):
            raise ValueError(
                "instance_default_text_search_config config option has an invalid value"
            )

        if not postgresql_client.validate_group_map(self.state.config.ldap_map):
            raise ValueError("ldap_map config option has an invalid value")

        if self.state.config.request_date_style and not postgresql_client.validate_date_style(
            self.state.config.request_date_style
        ):
            raise ValueError("request_date_style config option has an invalid value")

        if self.state.config.request_time_zone not in postgresql_client.get_postgresql_timezones():
            raise ValueError("request_time_zone config option has an invalid value")

        if (
            self.state.config.storage_default_table_access_method
            not in postgresql_client.get_postgresql_default_table_access_methods()
        ):
            raise ValueError(
                "storage_default_table_access_method config option has an invalid value"
            )

    def build_relations_user_databases_map(
        self, postgresql_client: PostgreSQLClient, client_relations: list[Relation]
    ) -> dict:
        """Build the user->databases map for all relations (port).

        The Patroni render turns the map into per-user pg_hba rules.
        """
        # Copy relations users directly instead of waiting for them to be created.
        user_database_map = self.database_manager.collect_user_relations()

        if (
            not self.state.application.is_cluster_initialised
            or not self.patroni_manager.member_started
        ):
            user_database_map.update({
                USER: "all",
                REPLICATION_USER: "all",
                REWIND_USER: "all",
            })
            return user_database_map
        hosts = (
            [True, False]
            if self.state.peer.is_connectivity_enabled and self.primary_endpoint()
            else [self.state.peer.is_connectivity_enabled]
        )
        for current_host in hosts:
            try:
                for user in postgresql_client.list_users(current_host=current_host):
                    if user in (
                        "backup",
                        "monitoring",
                        "operator",
                        "postgres",
                        "replication",
                        "rewind",
                        "charmed_databases_owner",
                    ):
                        continue
                    if databases := ",".join(
                        sorted(
                            postgresql_client.list_accessible_databases_for_user(
                                user, current_host=current_host
                            )
                        )
                    ):
                        user_database_map[user] = databases
                    else:
                        logger.debug(f"User {user} has no databases to connect to")
                    # Add "landscape" superuser by default when a "db-admin" relation exists.
                    if any(True for relation in client_relations if relation.name == "db-admin"):
                        user_database_map["landscape"] = "all"
                if postgresql_client.list_access_groups(current_host=current_host) != set(
                    ACCESS_GROUPS
                ):
                    user_database_map.update({
                        USER: "all",
                        REPLICATION_USER: "all",
                        REWIND_USER: "all",
                    })
                return user_database_map
            except PostgreSQLBaseError as e:
                logger.debug(f"Failing to get users with {e}")
                continue
        logger.debug("build_relations_user_databases_map: Unable to get users")
        user_database_map.update({
            USER: "all",
            REPLICATION_USER: "all",
            REWIND_USER: "all",
        })
        return user_database_map

    @property
    def _are_passwords_set(self) -> bool:
        passes = [
            self.state.application.user_password,
            self.state.application.replication_password,
            self.state.application.rewind_password,
            self.state.application.patroni_password,
        ]
        if self.state.substrate == Substrates.VM:
            passes.append(self.state.application.raft_password)
        return all(passes)

    def get_statuses(
        self, scope: AdvancedStatusesScope, recompute: bool = False
    ) -> list[StatusObject]:
        """Compute the manager's statuses.

        The invalid-config blocked must be re-surfaced here on EVERY collect:
        ops applies the collect result last, so a directly-written blocked
        only lives until hook end, and the status store is wiped by the
        update-status recompute. The durable signal is a per-unit peer-databag
        flag (the LogicalReplicationManager pattern).
        """
        if scope == "unit" and (message := self.state.peer.data.get(CONFIGURATION_ERROR_KEY)):
            return [StatusObject(status="blocked", message=message)]
        return [GeneralStatuses.ACTIVE_IDLE.value]

    def block_on_configuration_error(self, message: str = CONFIGURATION_ERROR_MESSAGE) -> None:
        """Persist an invalid-config state (unit scope) for the collect replay."""
        self.state.peer.data[CONFIGURATION_ERROR_KEY] = message
        self.state.add_status_if_not_present(
            StatusObject(status="blocked", message=message), scope="unit", component=self.name
        )

    def clear_configuration_error(self, message: str | None = None) -> None:
        """Clear the persisted invalid-config state once its condition resolves.

        With a message, only clear when the stored message matches, so the
        config-validation sites never lift a plugin/dependency block.
        """
        stored = self.state.peer.data.get(CONFIGURATION_ERROR_KEY)
        if stored is None or (message is not None and stored != message):
            return
        self.state.peer.data.pop(CONFIGURATION_ERROR_KEY, None)
        self.state.remove_status_if_present(
            StatusObject(status="blocked", message=stored), scope="unit", component=self.name
        )
