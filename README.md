# Charmed PostgreSQL VM and K8s operators

This repository contains the Charmed PostgreSQL VM and K8s operators, each in its own directory:

- [`machines/`](machines): Charmed PostgreSQL VM Operator
- [`kubernetes/`](kubernetes): Charmed PostgreSQL K8s operator

## Charmed PostgreSQL VM Operator

[![CharmHub Badge](https://charmhub.io/postgresql/badge.svg?channel=14%2Fstable)](https://charmhub.io/postgresql?channel=14%2Fstable)
[![Release](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/release.yaml/badge.svg?branch=14%2Fedge)](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/release.yaml?query=branch%3A14%2Fedge)
[![Tests](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/ci.yaml/badge.svg?branch=14%2Fedge)](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/ci.yaml?query=branch%3A14%2Fedge)
[![Scan](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/tiobe_scan_14.yaml/badge.svg?branch=14%2Fedge)](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/tiobe_scan_14.yaml)


This repository contains a charmed operator for deploying [PostgreSQL](https://www.postgresql.org/about/) on virtual machines via the [Juju orchestration engine](https://juju.is/).

To learn more about how to deploy and operate Charmed PostgreSQL, see the [official documentation](https://canonical.com/data/postgresql/docs/14).

### Overview

This operator provides a PostgreSQL database with replication enabled: one primary instance and one (or more) hot standby replicas. The Operator in this repository is a Python script which wraps PostgreSQL versions distributed by Ubuntu Jammy series and adding [Patroni](https://github.com/zalando/patroni) on top of it, providing lifecycle management and handling events (install, configure, integrate, remove, etc).

### Basic usage

#### Deployment

Bootstrap a [lxd controller](https://juju.is/docs/olm/lxd#heading--create-a-controller) and create a new Juju model:

```shell
juju add-model sample-model
```

To deploy a single unit of PostgreSQL using its [default configuration](machines/config.yaml), run the following command:

```shell
juju deploy postgresql --channel 14/stable
```

It is customary to use PostgreSQL with replication to ensure high availability. A replica is equivalent to a juju unit.

To deploy PostgreSQL with multiple replicas, specify the number of desired units with the `-n` option:

```shell
juju deploy postgresql --channel 14/stable -n <number_of_units>
```

To add replicas to an existing deployment, see the [Add replicas](#add-replicas) section.

>[!TIP]
>It is generally recommended to have an odd number of units to avoid a "[split-brain](https://en.wikipedia.org/wiki/Split-brain_(computing))" scenario

#### Primary replica

To retrieve the primary replica, use the action `get-primary` on any of the units running PostgreSQL.

```shell
juju run postgresql/leader get-primary
```

Similarly, the primary replica is displayed as a status message in `juju status`. Note that this hook gets called at regular time intervals, so the primary may be outdated if the status hook has not been called recently.

#### Replication

##### Add replicas

To add more replicas one can use the `juju add-unit` functionality i.e.

```shell
juju add-unit postgresql -n <number_of_units_to_add>
```

The implementation of `add-unit` allows the operator to add more than one unit, but functions internally by adding one replica at a time. This is done to avoid multiple replicas syncing from the primary at the same time.

##### Remove replicas

To scale down the number of replicas the `juju remove-unit` functionality may be used i.e.

```shell
juju remove-unit postgresql <name_of_unit_1> <name_of_unit_2>
```

The implementation of `remove-unit` allows the operator to remove more than one unit. The functionality of `remove-unit` functions by removing one replica at a time to avoid downtime.

#### Password rotation

##### Charm users

To rotate the password of users internal to the Charmed PostgreSQL operator, use the `set-password` action as follows:

```shell
juju run postgresql/leader set-password username=<user> password=<password>
```

>[!NOTE]
>Currently, internal users are `operator`, `replication`, `backup` and `rewind`. These users should not be used outside the operator.

##### Integrated (related) application users

To rotate the passwords of users created for integrated applications, the integration to Charmed PostgreSQL should be removed and re-created. This process will generate a new user and password for the application (and remove the old user).

### Integrations (Relations)

Supported [integrations](https://juju.is/docs/olm/relations):

##### New `postgresql_client` interface

Current charm relies on [Data Platform libraries](https://charmhub.io/data-platform-libs). Your
application should define an interface in `metadata.yaml`:

```yaml
requires:
  database:
    interface: postgresql_client
```

Please read the usage documentation of the
[data_interfaces](https://charmhub.io/data-platform-libs/libraries/data_interfaces) library for
more information about how to enable a PostgreSQL interface in your application.

Relations to new applications are supported via the `postgresql_client` interface. To create a
relation to another application:

juju `v2.x`:

```shell
juju relate postgresql <application_name>
```

juju `v3.x`:

```shell
juju integrate postgresql <application_name>
```

To remove a relation:

```shell
juju remove-relation postgresql <application_name>
```

##### Legacy `pgsql` interface

We have also added support for the two database legacy relations from the [original version](https://launchpad.net/postgresql-charm) of the charm via the `pgsql` interface. Please note that these relations will be deprecated.

 ```shell
juju relate postgresql:db mailman3-core
juju relate postgresql:db-admin landscape-server
```

##### `tls-certificates` interface

The Charmed PostgreSQL Operator also supports TLS encryption on internal and external connections. Below is an example of enabling TLS with the [self-signed certificates charm](https://charmhub.io/self-signed-certificates).

```shell
# Deploy the self-signed certificates TLS operator. 
juju deploy self-signed-certificates --config ca-common-name="Example CA"

# Enable TLS via relation.
juju integrate postgresql self-signed-certificates

# Disable TLS by removing relation.
juju remove-relation postgresql self-signed-certificates
```

>[!WARNING]
>The TLS settings shown here are for self-signed-certificates, which are not recommended for production clusters. See the guide [Security with X.509 certificates](https://charmhub.io/topics/security-with-x-509-certificates) for an overview of available certificates charms.

### Security

Security issues in the Charmed PostgreSQL Operator can be reported through [private security reports](https://github.com/canonical/postgresql-single-kernel-library/security/advisories/new) on GitHub.
For more information, see the [Security policy](SECURITY.md).

### Contributing

* For best practices on how to write and contribute to charms, see the [Juju SDK docs](https://juju.is/docs/sdk/how-to)
* For more specific developer guidance for contributions to Charmed PostgreSQL, see the file [CONTRIBUTING.md](CONTRIBUTING.md)
* Report security issues for the Charmed PostgreSQL Operator through [LaunchPad](https://wiki.ubuntu.com/DebuggingSecurity#How%20to%20File).
* Report technical issues, bug reports and feature requests through the [GitHub Issues tab](https://github.com/canonical/postgresql-single-kernel-library/issues).

### Licensing and trademark

The Charmed PostgreSQL Operator is distributed under the [Apache Software License, version 2.0](LICENSE). It installs, operates and depends on [PostgreSQL](https://www.postgresql.org/ftp/source/), which is licensed under the [PostgreSQL License](https://www.postgresql.org/about/licence/), a liberal Open Source license similar to the BSD or MIT licenses.

PostgreSQL is a trademark or registered trademark of PostgreSQL Global Development Group. Other trademarks are property of their respective owners.

## Charmed PostgreSQL K8s operator
[![CharmHub Badge](https://charmhub.io/postgresql-k8s/badge.svg?channel=14%2Fstable)](https://charmhub.io/postgresql-k8s?channel=14%2Fstable)
[![Release](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/release.yaml/badge.svg?branch=14%2Fedge)](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/release.yaml?query=branch%3A14%2Fedge)
[![Tests](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/ci.yaml/badge.svg?branch=14%2Fedge)](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/ci.yaml?query=branch%3A14%2Fedge)
[![Scan](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/tiobe_scan_14.yaml/badge.svg?branch=14%2Fedge)](https://github.com/canonical/postgresql-single-kernel-library/actions/workflows/tiobe_scan_14.yaml)

This repository contains a charmed operator for deploying [PostgreSQL](https://www.postgresql.org/about/) on Kubernetes via the [Juju orchestration engine](https://juju.is/).

To learn more about how to deploy and operate Charmed PostgreSQL K8s, see the [official documentation](https://canonical.com/data/postgresql/docs/14).

### Usage

Bootstrap a Kubernetes (e.g. [Multipass-based MicroK8s](https://discourse.charmhub.io/t/charmed-environment-charm-dev-with-canonical-multipass/8886)) and create a new model using Juju 3.6+:

```shell
juju add-model postgresql-k8s
juju deploy postgresql-k8s --channel 14/stable --trust
```

**Note:** the `--trust` flag is required because the charm and Patroni need to create some K8s resources.

**Note:** the above model must be created on K8s environment. Use [another](https://charmhub.io/postgresql) charm for VMs!

To confirm the deployment, you can run:

```shell
juju status --watch 1s
```

Once PostgreSQL starts up, it will be running on the default port (5432).

If required, you can remove the deployment completely by running:

```shell
juju destroy-model postgresql-k8s --destroy-storage --yes
```

**Note:** the `--destroy-storage` will delete any data persisted by PostgreSQL.

### Documentation

This operator provides a PostgreSQL database with replication enabled: one primary instance and one (or more) hot standby replicas. The Operator in this repository is a Python-based framework which wraps PostgreSQL distributed by Ubuntu Jammy and adding [Patroni](https://github.com/zalando/patroni) on top of it, providing lifecycle management and handling events (install, configure, integrate, remove, etc).

Please follow the [tutorial guide](https://discourse.charmhub.io/t/charmed-postgresql-k8s-documenation/9307) with detailed explanation how to access DB, configure cluster, change credentials and/or enable TLS.

### Integrations ([relations](https://juju.is/docs/olm/relations))

The charm supports modern `postgresql_client` and legacy `pgsql` interfaces (in a backward compatible mode).

**Note:** do NOT relate both modern and legacy interfaces simultaneously!


#### Modern interfaces

This charm provides modern ['postgresql_client' interface](https://github.com/canonical/charm-relation-interfaces). Applications can easily connect PostgreSQL using ['data_interfaces' library](https://charmhub.io/data-platform-libs/libraries/data_interfaces) from ['data-platform-libs'](https://github.com/canonical/data-platform-libs/).

##### Modern `postgresql_client` interface (`database` endpoint):

Adding a relation is accomplished with `juju relate` (or `juju integrate` for Juju 3.x) via endpoint `database`. Example:

```shell
# Deploy Charmed PostgreSQL cluster with 3 nodes
juju deploy postgresql-k8s --channel 14/stable -n 3 --trust --channel 14

# Deploy the relevant application charms
juju deploy mycharm

# Relate PostgreSQL with your application
juju relate postgresql-k8s:database mycharm:database

# Check established relation (using postgresql_client interface):
juju status --relations

# Example of the properly established relation:
# > Relation provider          Requirer          Interface          Type
# > postgresql-k8s:database    mycharm:database  postgresql_client  regular
```

#### Legacy interfaces

**Note:** Legacy relations are deprecated and will be discontinued on future releases. Usage should be avoided.

##### Legacy `pgsql` interface (`db` and `db-admin` endpoints):

This charm supports legacy interface `pgsql` from the previous [PostgreSQL charm](https://launchpad.net/postgresql-charm):

```shell
juju deploy postgresql-k8s --channel 14/stable --trust 
juju deploy finos-waltz-k8s --channel edge
juju relate postgresql-k8s:db finos-waltz-k8s
```

**Note:** The endpoint `db-admin` provides the same legacy interface `pgsql` with PostgreSQL admin-level privileges. It is NOT recommended to use it from security point of view.

### OCI Images

This charm uses pinned and tested version of the [charmed-postgresql](https://github.com/canonical/charmed-postgresql-rock/pkgs/container/charmed-postgresql) rock.

### Security

Security issues in the Charmed PostgreSQL K8s Operator can be reported through [private security reports](https://github.com/canonical/postgresql-single-kernel-library/security/advisories/new) on GitHub.
For more information, see the [Security policy](SECURITY.md).

### Contributing

Please see the [Juju SDK docs](https://documentation.ubuntu.com/juju/3.6/) for guidelines on enhancements to this charm following best practice guidelines, and [CONTRIBUTING.md](CONTRIBUTING.md) for developer guidance.

### License

The Charmed PostgreSQL K8s Operator [is distributed](LICENSE) under the Apache Software License, version 2.0.
It installs/operates/depends on [PostgreSQL](https://www.postgresql.org/ftp/source/), which [is licensed](https://www.postgresql.org/about/licence/) under PostgreSQL License, a liberal Open Source license, similar to the BSD or MIT licenses.

### Trademark Notice

PostgreSQL is a trademark or registered trademark of PostgreSQL Global Development Group.
Other trademarks are property of their respective owners.
