# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

# Preserve existing offers when introducing count, avoiding their destruction and recreation.
moved {
  from = juju_offer.postgresql_database_offer
  to   = juju_offer.postgresql_database_offer[0]
}

resource "juju_offer" "postgresql_database_offer" {
  count = length(var.offered_endpoints) > 0 ? 1 : 0

  model_uuid = local.model_uuid
  name       = "postgresql-database-offer"

  application_name = juju_application.machine_postgresql.name
  endpoints        = var.offered_endpoints
}
