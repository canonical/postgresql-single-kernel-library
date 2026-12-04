# Copyright 2022 Canonical Ltd.
# See LICENSE file for licensing details.

"""A collection of utility functions that are used in the charm."""

import os
import pwd
import re
import secrets
import ssl
import string
from asyncio import as_completed, create_task, run, wait
from contextlib import suppress
from ssl import CERT_NONE, create_default_context
from typing import Any

from httpx import AsyncClient, BasicAuth, HTTPError

from ..config.enums import Substrates
from ..config.literals import API_REQUEST_TIMEOUT, PATRONI_CLUSTER_STATUS_ENDPOINT


def unit_name_to_pod_name(unit_name: str) -> str:
    """Converts unit name to pod name.

    Args:
        unit_name: name in "postgresql-k8s/0" format.

    Returns:
        pod name in "postgresql-k8s-0" format.
    """
    return unit_name.replace("/", "-")


def new_password() -> str:
    """Generate a random password string.

    Returns:
       A random password string.
    """
    choices = string.ascii_letters + string.digits
    password = "".join([secrets.choice(choices) for _ in range(16)])
    return password


def split_mem(mem_str) -> tuple:
    """Split a memory string into a number and a unit.

    Args:
        mem_str: a string representing a memory value, e.g. "1Gi"
    """
    pattern = r"^(\d+)(\w+)$"
    parts = re.match(pattern, mem_str)
    if parts:
        return parts.groups()
    return None, "No unit found"


def any_memory_to_bytes(mem_str) -> int:
    """Convert a memory string to bytes.

    Args:
        mem_str: a string representing a memory value, e.g. "1Gi"
    """
    units = {
        "KI": 1024,
        "K": 10**3,
        "MI": 1048576,
        "M": 10**6,
        "GI": 1073741824,
        "G": 10**9,
        "TI": 1099511627776,
        "T": 10**12,
    }
    try:
        num = int(mem_str)
        return num
    except ValueError as e:
        memory, unit = split_mem(mem_str)
        unit = unit.upper()
        if unit not in units:
            raise ValueError(f"Invalid memory definition in '{mem_str}'") from e

        num = int(memory)
        return int(num * units[unit])


def any_cpu_to_cores(cpu_str) -> int:
    """Convert a CPU string to cores.

    Args:
        cpu_str: a string representing a CPU value, as integer or millis
    """
    if cpu_str.endswith("m"):
        # convert millis to cores, undercommited
        return int(cpu_str[:-1]) // 1000
    return int(cpu_str)


def label2name(label: str) -> str:
    """Convert a unit label (with `-`) to a unit name (with `/`).

    Args:
        label: The label to convert.

    Returns:
        The converted name.
    """
    return "/".join(label.rsplit("-", 1))


def bracket_ipv6_host(host: str | None) -> str | None:
    """Quote an IPv6 literal so it is valid in a URL authority (RFC 3986).

    An IPv6 literal in a URL must be bracketed, otherwise the client parses
    the address at the first colon. Other hosts (and None) pass through, as
    does a literal that is already bracketed.

    Args:
        host: a bare host name or address, or None.

    Returns:
        The host, bracketed when it is an IPv6 literal.
    """
    return f"[{host}]" if host and ":" in host and not host.startswith("[") else host


def render_file(
    substrate: Substrates, path: str, content: str, mode: int, change_owner: bool = True
) -> None:
    """Write a content rendered from a template to a file.

    Args:
        substrate: Charm substrate.
        path: the path to the file.
        content: the data to be written to the file.
        mode: access permission mask applied to the
          file using chmod (e.g. 0o640).
        change_owner: whether to change the file owner
          to the _daemon_ user.
    """
    # TODO: keep this method to use it also for generating replication configuration files and
    # move it to an utils / helpers file.
    # Write the content to the file.
    with open(path, "w+") as file:
        file.write(content)
    # Ensure correct permissions are set on the file.
    os.chmod(path, mode)
    if change_owner:
        _change_owner(substrate, path)


def create_directory(substrate: Substrates, path: str, mode: int) -> None:
    """Creates a directory.

    Args:
        substrate: Charm substrate.
        path: the path of the directory that should be created.
        mode: access permission mask applied to the
          directory using chmod (e.g. 0o640).
    """
    os.makedirs(path, mode=mode, exist_ok=True)
    # Ensure correct permissions are set on the directory.
    os.chmod(path, mode)
    _change_owner(substrate, path)


def _change_owner(substrate: Substrates, path: str) -> None:
    """Change the ownership of a file or a directory to the postgres user.

    Args:
        substrate: Charm substrate.
        path: path to a file or directory.
    """
    try:
        # Get the uid/gid for the _daemon_ user.
        user_database = (
            pwd.getpwnam("_daemon_") if substrate == Substrates.VM else pwd.getpwnam("postgres")
        )
        # Set the correct ownership for the file or directory.
        os.chown(path, uid=user_database.pw_uid, gid=user_database.pw_gid)
    except KeyError:
        # Ignore non existing user error when it wasn't created yet.
        pass


def _build_ssl_context(cafile: str, verify: bool = True):
    """Build the TLS context for one request round (loaded once, not per request)."""
    ssl_ctx = create_default_context()
    if verify:
        # An absent bundle falls back to the default (system trust) context; an
        # existing but empty or otherwise invalid bundle (e.g. the charm-local
        # peer_ca_bundle.pem pre-created empty on K8s start, or emptied while
        # the unit's storage is being detached) raises ssl.SSLError
        # [X509: NO_CERTIFICATE_OR_CRL_FOUND] here, which previously escaped
        # get_primary and crashed hooks like data-storage-detaching. Treat it
        # like a missing bundle so the caller surfaces the intended RetryError.
        with suppress(FileNotFoundError, ssl.SSLError):
            ssl_ctx.load_verify_locations(cafile=cafile)
    else:
        ssl_ctx.check_hostname = False
        ssl_ctx.verify_mode = CERT_NONE
    return ssl_ctx


async def _httpx_get_request(url: str, client: AsyncClient) -> dict[str, Any] | None:
    try:
        return (await client.get(url)).raise_for_status().json()
    except (HTTPError, ValueError):
        return None


async def _async_get_request(
    uri: str, endpoints: list[str], cafile: str, auth: BasicAuth | None, verify: bool = True
) -> dict[str, Any] | None:
    if not endpoints:
        return None
    # One client (and one TLS context) per request round: building an AsyncClient
    # per request per endpoint forced a fresh TCP+TLS handshake for every member
    # contact (measured 34.3 handshakes per update-status hook on the round-5
    # hot path), while a shared client pools the round's connections.
    # Patroni is reached directly: never through the proxy configured in the hook environment.
    ssl_ctx = _build_ssl_context(cafile, verify)
    async with AsyncClient(
        auth=auth, timeout=API_REQUEST_TIMEOUT, verify=ssl_ctx, trust_env=False
    ) as client:
        # Local-first: the unit's own endpoint comes first in the ordered list and
        # usually answers, so probe it alone before fanning out. The fan-out is
        # kept as the fallback so the any-member liveness semantics are preserved
        # (the local unit may be down, e.g. during a refresh).
        if endpoints and (
            result := await _httpx_get_request(
                f"https://{bracket_ipv6_host(endpoints[0])}:8008{uri}", client
            )
        ):
            return result
        tasks = [
            create_task(_httpx_get_request(f"https://{bracket_ipv6_host(ip)}:8008{uri}", client))
            for ip in endpoints
        ]
        for task in as_completed(tasks):
            if result := await task:
                for task in tasks:
                    task.cancel()
                await wait(tasks)
                return result


def parallel_patroni_get_request(
    uri: str,
    endpoints: list[str],
    cafile: str,
    auth: BasicAuth | None = None,
    verify: bool = True,
) -> dict[str, Any] | None:
    """Call all possible patroni endpoints in parallel."""
    return run(_async_get_request(uri, endpoints, cafile, auth, verify))


def patroni_cluster_view(
    endpoints: list[str],
    cafile: str,
    auth: BasicAuth | None = None,
    verify: bool = True,
) -> dict[str, Any] | None:
    """The /cluster view of the member holding the leader lock.

    A member cut off from the Raft majority keeps answering /cluster with
    the leader it last saw, so the view is read from the member answering
    /primary with 200, which Patroni does only on the lock holder. The
    first view only supplies the members' addresses. Without a lock holder,
    during a failover or in a standby cluster, it is kept.
    """
    cluster_uri = f"/{PATRONI_CLUSTER_STATUS_ENDPOINT}"
    if not (view := parallel_patroni_get_request(cluster_uri, endpoints, cafile, auth, verify)):
        return None
    hosts = {member["name"]: member.get("host") for member in view["members"]}
    primary = parallel_patroni_get_request("/primary", endpoints, cafile, auth, verify)
    if not (host := hosts.get((primary or {}).get("patroni", {}).get("name"))):
        return view
    return parallel_patroni_get_request(cluster_uri, [host], cafile, auth, verify) or view
