#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Real-deploy integration test for the postgres terraform module.

Applies the module into the pre-created ``testing`` model and waits for
active/idle. With ``TF_PROVIDER_CONSTRAINT`` set (e.g. ``~> 1.0``) it deploys
from a consumer root pinning that juju provider constraint, so the module is
exercised under the v1 line as well as its default (v2).

CI runs this module twice: once against the charm from Charmhub, and once
(``TERRAFORM_CHARM_SOURCE=local``) also refreshing to the locally packed charm.
"""

import json
import logging
import os
import shutil
import subprocess
from pathlib import Path

import jubilant
import pytest
from tests.integration.helpers.juju import (
    blocked_on_incompatible_refresh,
    units_status_reset_after,
)

pytestmark = pytest.mark.k8s_only

_JUJU_PROVIDER = "registry.terraform.io/juju/juju"

REPO_ROOT = Path(__file__).resolve().parents[5]
TERRAFORM_MODULE = REPO_ROOT / "terraform" / "k8s"
APP = "postgresql-k8s"
TIMEOUT = 20 * 60
# Allow the forced (or accepted) refresh to settle before checking the final state.
REFRESH_TIMEOUT = 30 * 60
# `terraform apply` blocks until the charm's units are created, so give it the deploy budget.
TF_TIMEOUT = 15 * 60
TF_BINARY = os.getenv("TF_BINARY") or "terraform"
# When set (e.g. "~> 1.0"), deploy from a consumer root that pins the juju provider to that
# constraint instead of applying the module directly; unset applies the module as-is (v2.x).
PROVIDER_CONSTRAINT = os.getenv("TF_PROVIDER_CONSTRAINT")
# `charmhub`: test the module against the charm it deploys from Charmhub.
# `local`: additionally refresh the deployed application to the locally packed charm.
CHARM_SOURCE = os.getenv("TERRAFORM_CHARM_SOURCE") or "charmhub"
# Storage directives for the postgresql-k8s charm: archive, data, logs, temp.
STORAGE = '{"data"="2G","archive"="1G","logs"="1G","temp"="512M"}'
# A string-typed postgresql-k8s config option (profile) — drives the `config` variable.
CONFIG = '{"profile"="testing"}'


def _run_terraform(
    cwd: Path, timeout: int, *args: str, capture: bool = False
) -> subprocess.CompletedProcess:
    # Stream by default so the slow init/apply show live progress; capture only when the
    # caller reads stdout (else `.stdout` is None). Timeout so a stall fails fast.
    return subprocess.run(
        [TF_BINARY, *args],
        cwd=str(cwd),
        check=True,
        timeout=timeout,
        capture_output=capture,
        text=capture,
    )


def _build_consumer_root(root: Path, module: Path, constraint: str) -> None:
    # A downstream root that sources the module and pins the juju provider via a sibling
    # constraint, so init resolves the major the consumer asked for. Forwards the deploy vars.
    root.mkdir(parents=True, exist_ok=True)
    (root / "versions.tf").write_text(
        "terraform {\n"
        '  required_version = ">= 1.6.6"\n'
        "  required_providers {\n"
        "    juju = {\n"
        '      source  = "juju/juju"\n'
        f'      version = "{constraint}"\n'
        "    }\n"
        "  }\n"
        "}\n"
    )
    (root / "main.tf").write_text(
        'variable "model_uuid" { type = string }\n'
        'variable "constraints" { type = string }\n'
        'variable "storage_directives" { type = map(string) }\n'
        'variable "config" { type = map(string) }\n'
        'module "postgres" {\n'
        f'  source             = "{module}/"\n'
        "  model_uuid         = var.model_uuid\n"
        "  constraints        = var.constraints\n"
        "  storage_directives = var.storage_directives\n"
        "  config             = var.config\n"
        "}\n"
        'output "application_name" {\n'
        "  value = module.postgres.application_name\n"
        "}\n"
        'output "offers" {\n'
        "  value = module.postgres.offers\n"
        "}\n"
    )


def test_terraform_apply_deploys_postgresql(
    juju: jubilant.Juju, tmp_path: Path, architecture: str
) -> None:
    """The module must apply postgresql-k8s with storage/config, reach active/idle, and expose outputs."""
    if shutil.which(TF_BINARY) is None:
        pytest.skip(f"{TF_BINARY} not found on PATH")

    model_uuid = juju.show_model().model_uuid

    # Apply the module directly (default, v2.x) or from a consumer root pinning the provider
    # major via TF_PROVIDER_CONSTRAINT — same `-var` strings drive both paths.
    deploy_dir = tmp_path / "consumer" if PROVIDER_CONSTRAINT else TERRAFORM_MODULE
    if PROVIDER_CONSTRAINT:
        _build_consumer_root(deploy_dir, TERRAFORM_MODULE, PROVIDER_CONSTRAINT)

    _run_terraform(deploy_dir, TF_TIMEOUT, "init", "-input=false")

    # Guard against the v1 leg silently degrading to a second v2 run (e.g. if
    # TF_PROVIDER_CONSTRAINT stopped reaching the test): assert init actually resolved the
    # juju provider major this leg intends — 1 when pinned to `~> 1.0`, else the module's own.
    versions = _run_terraform(deploy_dir, TF_TIMEOUT, "version", "-json", capture=True)
    resolved = json.loads(versions.stdout)["provider_selections"][_JUJU_PROVIDER]
    expected_major = "1" if PROVIDER_CONSTRAINT == "~> 1.0" else "2"
    assert resolved.split(".")[0] == expected_major, (
        f"expected juju provider major {expected_major}, resolved {resolved}"
    )

    _run_terraform(
        deploy_dir,
        TF_TIMEOUT,
        "apply",
        "-auto-approve",
        "-input=false",
        "-var",
        f"model_uuid={model_uuid}",
        # Deploy for the runner's arch, not the module's hardcoded `arch=amd64` (unschedulable on arm64).
        "-var",
        f"constraints=arch={architecture}",
        "-var",
        f"storage_directives={STORAGE}",
        "-var",
        f"config={CONFIG}",
    )

    juju.wait(
        lambda status: (
            jubilant.all_active(status, APP)
            and jubilant.all_agents_idle(status, APP)
            and "postgresql-database-offer" in status.offers
            and status.offers["postgresql-database-offer"].app == APP
            and "database" in status.offers["postgresql-database-offer"].endpoints
        ),
        error=lambda status: jubilant.any_error(status, APP),
        timeout=TIMEOUT,
    )

    # The module exposes an `application_name` output; assert it reflects the deployed app.
    # capture=True so `.stdout` holds the value instead of streaming to the log.
    output = _run_terraform(
        deploy_dir, TF_TIMEOUT, "output", "-raw", "application_name", capture=True
    )
    assert output.stdout.strip() == APP, f"application_name output: {output.stdout!r}"

    offers = _run_terraform(deploy_dir, TF_TIMEOUT, "output", "-json", "offers", capture=True)
    offer_urls = json.loads(offers.stdout)
    assert set(offer_urls) == {"database"}
    assert offer_urls["database"].endswith(".postgresql-database-offer"), (
        f"unexpected database offer URL: {offer_urls['database']!r}"
    )


@pytest.mark.skipif(CHARM_SOURCE != "local", reason="TERRAFORM_CHARM_SOURCE != local")
def test_refresh_to_local_charm(
    juju: jubilant.Juju, charm: str, charm_resources: dict[str, str]
) -> None:
    """The application deployed by the module must refresh to the locally packed charm."""
    # The juju provider cannot deploy a local charm, so refresh the terraform-deployed
    # application (from Charmhub) to the charm packed from this branch.
    unit = next(iter(juju.status().apps[APP].units))
    juju.run(unit=unit, action="pre-refresh-check")
    juju.wait(lambda status: jubilant.all_agents_idle(status, APP), timeout=TIMEOUT)
    juju.refresh(app=APP, path=charm, resources=charm_resources)

    # The compatibility check runs on the charm's first hook after the refresh: unreleased
    # charm builds block ("Refresh incompatible"), released-style ones don't.
    # Snapshot the statuses so the final wait can tell the post-refresh state from this
    # pre-refresh one (also active and idle).
    stale_sinces = {
        unit_name: unit.workload_status.since
        for unit_name, unit in juju.status().apps[APP].units.items()
    }
    try:
        juju.wait(
            lambda status: blocked_on_incompatible_refresh(status, APP),
            error=lambda status: jubilant.any_error(status, APP),
            # The block is set and re-asserted on the ~5 min update-status cadence.
            timeout=TIMEOUT,
        )
    except TimeoutError:
        logging.info("No incompatibility block: waiting for the accepted refresh to settle")
    else:
        app_status = juju.status().apps[APP]
        # A single unit never pauses for `resume-refresh`; it only blocks on incompatibility.
        assert "Refresh incompatible" in app_status.app_status.message, (
            f"unexpected blocked status: {app_status.app_status.message!r}"
        )
        juju.run(
            unit=unit,
            action="force-refresh-start",
            params={"check-compatibility": False},
            wait=REFRESH_TIMEOUT,
        )

    # The `since` gate rules out the pre-refresh state (also active and idle): a refresh
    # that never progressed keeps the app blocked or waiting and fails the waits above.
    juju.wait(
        lambda status: (
            jubilant.all_active(status, APP)
            and jubilant.all_agents_idle(status, APP)
            and units_status_reset_after(status, APP, stale_sinces)
        ),
        error=lambda status: jubilant.any_error(status, APP),
        timeout=REFRESH_TIMEOUT,
    )
