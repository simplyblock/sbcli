"""The docker monitoring stack runs Prometheus, the Thanos sidecar and the
Thanos store gateway once per manager (``mode: global``). These tests pin down
what makes thanos-query read all of those replicas as one deduplicated data
source, rather than whichever single replica the swarm routing mesh handed it:

  * thanos-query discovers every task of a replicated service
    (``dns+tasks.<service>``), not the service's single virtual IP,
  * each Prometheus carries a ``replica`` external label of its own, which
    thanos-query and the compactor are told to deduplicate on,
  * one compactor works the bucket, never one per manager.
"""

from pathlib import Path

import pytest
import yaml
from jinja2 import Environment, FileSystemLoader

import simplyblock_core

SCRIPTS = Path(simplyblock_core.__file__).parent / "scripts"
THANOS_GRPC_PORT = "10901"


@pytest.fixture(scope="module")
def services():
    compose = yaml.safe_load((SCRIPTS / "docker-compose-swarm-monitoring.yml").read_text())
    return compose["services"]


@pytest.fixture(scope="module")
def prometheus_config():
    # Same Environment options as utils.render_and_deploy_alerting_configs.
    env = Environment(loader=FileSystemLoader(str(SCRIPTS)), trim_blocks=True, lstrip_blocks=True)
    rendered = env.get_template("prometheus.yml.j2").render(
        CLUSTER_ID="cluster-1", CLUSTER_SECRET="s3cret")
    return yaml.safe_load(rendered)


def flag_values(service, flag):
    prefix = f"--{flag}="
    return [arg[len(prefix):] for arg in service["command"] if str(arg).startswith(prefix)]


def test_query_discovers_every_task_of_each_store_service(services):
    stores = flag_values(services["thanos-query"], "store")

    assert sorted(stores) == [
        f"dns+tasks.thanos-sidecar:{THANOS_GRPC_PORT}",
        f"dns+tasks.thanos-store:{THANOS_GRPC_PORT}",
    ]


def test_every_store_address_names_a_service_of_this_stack(services):
    for address in flag_values(services["thanos-query"], "store"):
        service = address.removeprefix("dns+tasks.").rsplit(":", 1)[0]
        assert service in services, f"thanos-query points at {service!r}, which the stack does not run"


def test_a_global_store_service_is_never_addressed_by_its_virtual_ip(services):
    """A bare service name resolves to one virtual IP, so a service that runs
    a task per manager would be read through a single, arbitrary task."""
    for address in flag_values(services["thanos-query"], "store"):
        service = address.removeprefix("dns+tasks.").rsplit(":", 1)[0]
        if services[service].get("deploy", {}).get("mode") == "global":
            assert address.startswith("dns+tasks."), address


def test_each_prometheus_replica_labels_itself(services, prometheus_config):
    prometheus = services["prometheus"]

    assert prometheus_config["global"]["external_labels"]["replica"] == "${REPLICA}"
    assert "--enable-feature=expand-external-labels" in prometheus["command"]
    # Evaluated by swarm per task; a literal value would be the same on every
    # replica and leave Thanos nothing to deduplicate on.
    assert "REPLICA={{.Node.Hostname}}" in prometheus["environment"]


def test_jinja_rendering_keeps_the_scrape_credentials(prometheus_config):
    cluster_metrics = next(
        job for job in prometheus_config["scrape_configs"] if job["job_name"] == "cluster_metrics")

    assert cluster_metrics["basic_auth"] == {"username": "cluster-1", "password": "s3cret"}


def test_query_and_compactor_deduplicate_on_the_replica_label(services, prometheus_config):
    label = "replica"
    assert label in prometheus_config["global"]["external_labels"]

    assert flag_values(services["thanos-query"], "query.replica-label") == [label]
    assert flag_values(services["thanos-compactor"], "deduplication.replica-label") == [label]


def test_a_single_compactor_works_the_bucket(services):
    deploy = services["thanos-compactor"]["deploy"]

    assert deploy.get("mode") == "replicated"
    assert deploy.get("replicas") == 1
