resource "juju_offer" "postgresql_database_offer" {
  count = length(var.offered_endpoints) > 0 ? 1 : 0

  name             = "postgresql-database-offer"
  model_uuid       = local.model_uuid
  application_name = juju_application.k8s_postgresql.name
  endpoints        = var.offered_endpoints
}
