"""US3 tests: Dockerfiles, Kubernetes manifests and scale-out helpers. No Docker or cluster needed."""

import re
from collections import namedtuple
from pathlib import Path

import pytest
import yaml

from cloud.ingestion.fleet_state_manager import describe_assignment
from edge.drone_node.fake_drone import IDS_PER_REPLICA, make_fleet, resolve_first_id

ROOT = Path(__file__).resolve().parent.parent
K8S = ROOT / "deploy" / "k8s"

# service module -> its Dockerfile and image name
SERVICES = {
    "cloud.ingestion.fleet_state_manager": ("cloud/ingestion/Dockerfile", "aeroquanta/fleet-state-manager"),
    "cloud.route_service.server": ("cloud/route_service/Dockerfile", "aeroquanta/route-service"),
    "edge.drone_node.fake_drone": ("edge/drone_node/Dockerfile", "aeroquanta/drone-sim"),
    "edge.vertiport_node.fake_vertiport": ("edge/vertiport_node/Dockerfile", "aeroquanta/vertiport-sim"),
    "ui.server": ("ui/Dockerfile", "aeroquanta/control-center"),
}


def k8s_docs():
    for f in sorted(K8S.glob("*.yaml")):
        if f.name == "kustomization.yaml":
            continue
        for doc in yaml.safe_load_all(f.read_text()):
            if doc:
                yield f.name, doc


# ---- Dockerfiles --------------------------------------------------------------

@pytest.mark.parametrize("module", SERVICES)
def test_every_service_has_a_dockerfile_that_runs_it(module):
    dockerfile, _ = SERVICES[module]
    text = (ROOT / dockerfile).read_text()
    assert f'"-m", "{module}"' in text, "ENTRYPOINT must start this service"
    assert "PYTHONUNBUFFERED=1" in text, "logs must reach kubectl logs without buffering"
    assert re.search(r"^USER (?!root)", text, re.M), "run as a non-root user"
    # everything the image copies exists, and the service's own package is copied
    sources = re.findall(r"^COPY (\S+) ", text, re.M)
    for src in sources:
        assert (ROOT / src).exists(), f"{dockerfile} copies missing {src}"
    package_dir = "/".join(module.split(".")[:-1]) + "/"
    assert package_dir in sources


def test_build_script_builds_every_image_used_in_kubernetes():
    script = (ROOT / "deploy" / "build-images.sh").read_text()
    tag = re.search(r'TAG="\$\{TAG:-([^}]+)\}"', script).group(1)
    built = {f"aeroquanta/{name}:{tag}" for name, df in re.findall(r"^build (\S+)\s+(\S+)", script, re.M)}
    assert built == {f"{img}:{tag}" for _, img in SERVICES.values()}
    used = {c["image"] for _, d in k8s_docs()
            for c in d.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
            if c["image"].startswith("aeroquanta/")}
    assert used == built


# ---- Kubernetes manifests -------------------------------------------------------

def test_kustomization_lists_every_manifest():
    listed = set(yaml.safe_load((K8S / "kustomization.yaml").read_text())["resources"])
    assert listed == {f.name for f in K8S.glob("*.yaml")} - {"kustomization.yaml"}


def test_every_workload_selector_matches_its_pod_labels_and_disables_service_links():
    for name, d in k8s_docs():
        if d["kind"] in ("Deployment", "StatefulSet"):
            pod = d["spec"]["template"]
            sel = d["spec"]["selector"]["matchLabels"]
            assert sel.items() <= pod["metadata"]["labels"].items(), f"{name}: {d['metadata']['name']}"
        if d["kind"] in ("Deployment", "StatefulSet", "Job"):
            # Kafka reads KAFKA_* env vars as settings; injected service links would break it.
            assert d["spec"]["template"]["spec"].get("enableServiceLinks") is False


def test_every_service_selects_a_workload():
    pod_labels = [d["spec"]["template"]["metadata"]["labels"] for _, d in k8s_docs()
                  if d["kind"] in ("Deployment", "StatefulSet")]
    for name, d in k8s_docs():
        if d["kind"] == "Service":
            sel = d["spec"]["selector"]
            assert any(sel.items() <= labels.items() for labels in pod_labels), d["metadata"]["name"]


def test_cluster_settings_point_at_the_in_cluster_services():
    docs = {(d["kind"], d["metadata"]["name"]): d for _, d in k8s_docs()}
    assert docs[("ConfigMap", "aeroquanta-config")]["data"]["KAFKA_BOOTSTRAP"] == "kafka:9092"
    assert "@postgres:5432/" in docs[("Secret", "postgres-credentials")]["stringData"]["PG_DSN"]
    kafka_env = {e["name"]: e["value"] for e in
                 docs[("Deployment", "kafka")]["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert "PLAINTEXT://kafka:9092" in kafka_env["KAFKA_ADVERTISED_LISTENERS"]
    ext = docs[("Service", "kafka-external")]["spec"]["ports"][0]["nodePort"]
    assert f"EXTERNAL://localhost:{ext}" in kafka_env["KAFKA_ADVERTISED_LISTENERS"]


def test_scalable_workloads():
    docs = {d["metadata"]["name"]: d for _, d in k8s_docs() if d["kind"] in ("Deployment", "StatefulSet")}
    assert docs["fleet-state-manager"]["kind"] == "Deployment"
    sim = docs["drone-sim"]
    assert sim["kind"] == "StatefulSet"           # stable pod numbers -> distinct drone ids
    assert "auto" in sim["spec"]["template"]["spec"]["containers"][0]["args"]
    for single in ("kafka", "postgres", "vertiport-sim", "route-service"):
        assert docs[single]["spec"]["replicas"] == 1


# ---- scale-out helpers ----------------------------------------------------------------

def test_first_id_from_pod_ordinal():
    assert resolve_first_id("1", "") == 1
    assert resolve_first_id("auto", "drone-sim-0") == 1
    assert resolve_first_id("auto", "drone-sim-2") == 2 * IDS_PER_REPLICA + 1
    with pytest.raises(SystemExit):
        resolve_first_id("auto", "my-laptop")


def test_replicas_never_share_drone_ids():
    ids = [d.id for k in range(5) for d in make_fleet(10, first_id=resolve_first_id("auto", f"drone-sim-{k}"))]
    assert len(ids) == len(set(ids)) == 50
    assert ids[:2] == ["drone-001", "drone-002"] and "drone-4010" in ids


def test_partition_assignment_is_logged_readably():
    TP = namedtuple("TP", "topic partition")
    parts = [TP("drone.telemetry", 3), TP("drone.events", 1), TP("drone.telemetry", 0)]
    assert describe_assignment(parts) == "drone.events [1] drone.telemetry [0,3]"
    assert describe_assignment([]) == "none"


def test_simulators_and_control_center_reach_the_route_service():  # [US7]
    docs = {(d["kind"], d["metadata"]["name"]): d for _, d in k8s_docs()}
    cfg = docs[("ConfigMap", "aeroquanta-config")]["data"]
    svc = docs[("Service", "route-service")]["spec"]["ports"][0]
    assert cfg["ROUTE_SERVICE_ADDR"] == f"route-service:{svc['port']}"
    for kind, name in (("StatefulSet", "drone-sim"), ("Deployment", "vertiport-sim"), ("Deployment", "control-center")):
        refs = docs[(kind, name)]["spec"]["template"]["spec"]["containers"][0].get("envFrom", [])
        assert {"configMapRef": {"name": "aeroquanta-config"}} in refs, name
    cc = docs[("Deployment", "control-center")]["spec"]["template"]["spec"]["containers"][0]["envFrom"]
    assert {"secretRef": {"name": "ibm-quantum", "optional": True}} in cc   # IBM key is optional


def test_generated_grpc_code_matches_the_proto():  # [US7]
    from common.rpc import aeroquanta_pb2 as pb
    proto = (ROOT / "proto" / "aeroquanta.proto").read_text()
    for rpc in re.findall(r"rpc (\w+) \(", proto):
        assert rpc in pb.DESCRIPTOR.services_by_name["RouteService"].methods_by_name, rpc
    for msg in re.findall(r"^message (\w+)", proto, re.M):
        assert msg in pb.DESCRIPTOR.message_types_by_name, msg
