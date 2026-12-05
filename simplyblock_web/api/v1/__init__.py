import logging

import fdb
from flask import Flask, jsonify

from simplyblock_core import constants, fdb_client
from simplyblock_web import operations, utils
from simplyblock_web.auth_middleware import token_required

from . import (
    cluster,
    device,
    lvol,
    metrics,
    mgmt_node,
    pool,
    snapshot,
    storage_node,
    swagger_ui,
)

api = Flask('API v1')
api.url_map.strict_slashes = False
api.logger.setLevel(logging.DEBUG)
api.register_blueprint(cluster.bp)
api.register_blueprint(mgmt_node.bp)
api.register_blueprint(device.bp)
api.register_blueprint(lvol.bp)
api.register_blueprint(snapshot.bp)
api.register_blueprint(storage_node.bp)
api.register_blueprint(pool.bp)
api.register_blueprint(swagger_ui.bp, url_prefix=swagger_ui.SWAGGER_URL)
api.register_blueprint(metrics.bp)


@api.before_request
@token_required
def before_request():
    pass


@api.errorhandler(operations.ApiStopping)
def api_stopping(exc):
    """An operation asked for while the API stops was not started
    (simplyblock_web/operations.py): the client asks again."""
    return jsonify({"status": False, "error": f"The API is stopping; retry: {exc}"}), 503


@api.route('/', methods=['GET'])
def status():
    return utils.get_response("Live")


@api.route('/health/fdb', methods=['GET'])
def health_fdb():
    try:
        fdb_client.select_api_version()
        
        db = fdb.open(constants.KVD_DB_FILE_PATH)
        tr = db.create_transaction()

        tr.get(b"\x00")
        tr.commit().wait()

        return jsonify({
            "fdb_connected": True
        }), 200

    except Exception as e:
        return jsonify({
            "fdb_connected": False,
            "error": str(e)
        }), 503
    