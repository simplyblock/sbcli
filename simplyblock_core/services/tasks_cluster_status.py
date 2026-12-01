import json
import logging
import subprocess
import sys
import time

from graypy import GELFTCPHandler

from simplyblock_core import constants
from simplyblock_core.controllers import control_plane_controller

SBCLI_NAME = constants.SIMPLY_BLOCK_CLI_NAME

logger = logging.getLogger()

cluster_commands = [
    f"{SBCLI_NAME} cluster show",
    f"{SBCLI_NAME} cluster get-capacity",
    f"{SBCLI_NAME} cluster get-io-stats",
    f"{SBCLI_NAME} cluster get-logs --limit 1000",
    f"{SBCLI_NAME} lvol list --cluster-id",
]

def setup_logger():
    """Attach the stdout and GELF handlers to the module logger."""
    logger_handler = logging.StreamHandler(stream=sys.stdout)
    logger_handler.setFormatter(logging.Formatter('%(asctime)s: %(levelname)s: %(message)s'))
    gelf_handler = GELFTCPHandler('0.0.0.0', constants.GELF_PORT)
    logger.addHandler(gelf_handler)
    logger.addHandler(logger_handler)
    logger.setLevel(logging.DEBUG)

def execute_command(command):
    """Execute a shell command and return the result."""
    result = subprocess.run(command, shell=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return result

def succeeded(result, what) -> bool:
    """Whether the sbctl run *result* succeeded, logging its stderr accordingly.

    sbctl writes its own log to stderr, so stderr alone is not a failure: a
    node check that passed every probe still writes its INFO lines there, and
    logging them as an error put an empty-looking "Error for node" in the log
    for every node on every pass. A run fails on a non-zero exit or on an
    ERROR or CRITICAL line, and only those lines are reported.
    """
    problems = [line for line in (result.stderr or "").splitlines()
                if "ERROR" in line or "CRITICAL" in line]
    if result.returncode != 0 or problems:
        logger.error("%s failed (exit %s):\n%s", what, result.returncode,
                     "\n".join(problems) or result.stderr)
        return False
    if result.stderr:
        logger.debug("%s:\n%s", what, result.stderr)
    return True

def run_cluster_commands(cluster_id: str):
    """Fetch cluster ID and execute commands, logging results."""
    try:
        logger.info(f"Running commands for cluster ID: {cluster_id}")
        for command in cluster_commands:
            full_command = f"{command} {cluster_id}"
            logger.info(f"Executing command: {full_command}")
            result = execute_command(full_command)
            logger.debug(f"Output: {result.stdout}")
            succeeded(result, full_command)
    except Exception as e:
        logger.critical(f"Exception occurred: {e}")

def get_storage_node_ids(cluster_id: str):
    """Fetch the JSON output and extract storage node IDs."""
    try:
        command = f"{SBCLI_NAME} storage-node list --json --cluster-id " + cluster_id
        result = execute_command(command)
        if not succeeded(result, "Fetching the storage node list"):
            return []

        storage_nodes = json.loads(result.stdout)
        node_ids = [node["UUID"] for node in storage_nodes]
        logger.info(f"Fetched {len(node_ids)} storage node IDs.")
        return node_ids
    except Exception as e:
        logger.critical(f"Exception occurred while fetching storage node IDs: {e}")
        return []

def check_storage_node(node_id):
    """Run the storage-node check command for the given node ID."""
    try:
        command = f"{SBCLI_NAME} storage-node check {node_id}"
        logger.info(f"Checking storage node: {node_id}")
        result = execute_command(command)
        if result.stdout:
            logger.debug(f"Output for node {node_id}:\n{result.stdout}")
        succeeded(result, f"Check of node {node_id}")
    except Exception as e:
        logger.critical(f"Exception occurred while checking storage node {node_id}: {e}")

def list_clusters():
    """List all clusters and return their UUIDs."""
    try:
        command = f"{SBCLI_NAME} cluster list --json"
        result = execute_command(command)
        if not succeeded(result, "Fetching the cluster list"):
            return []
        
        output = result.stdout.strip()
        sanitized_output = output.replace("'", '"')  # Replace single quotes with double quotes
        try:
            clusters = json.loads(sanitized_output)
        except json.JSONDecodeError as err:
            logger.error(f"Failed to parse sanitized JSON: {err}")
            logger.debug(f"Sanitized output: {sanitized_output}")
            return []
        
        cluster_uuids = [cluster.get("UUID") for cluster in clusters if "UUID" in cluster]
        logger.info(f"Fetched {len(cluster_uuids)} cluster UUIDs: {cluster_uuids}")
        return cluster_uuids

    except Exception as e:
        logger.critical(f"Exception occurred while listing clusters: {e}", exc_info=True)
        return []

def main():
    setup_logger()
    logger.info("Starting SBCLI worker.")

    while True:
        control_plane_controller.wait_until_services_enabled("tasks-cluster-status")
        logger.info("Running cluster commands")
        clusters = list_clusters()
        print(clusters)
        for cluster in clusters:
            run_cluster_commands(cluster)

            logger.info("Running storage node checks")
            storage_node_ids = get_storage_node_ids(cluster)
            for node_id in storage_node_ids:
                check_storage_node(node_id)
            logger.info("Sleeping for 5 minutes...")
            time.sleep(300)


if __name__ == "__main__":
    main()
