import sys
import os
import logging

sys.path.insert(0, os.path.join(os.environ.get("LAMBDA_TASK_ROOT", ""), "src"))

from main import main, main_carroya, main_usados_renting, main_vendetunave, main_motor, main_autocosmos, main_elpais, main_autonal, main_facebook, main_meli_targets, main_meli_target
from fasecolda import refresh as refresh_fasecolda

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def handler(event, context):
    source = event.get("source", "all")
    results = {}

    if source in ("meli", "all"):
        try:
            main("carros")
            results["meli"] = "success"
            logger.info("ETL completed for meli")
        except Exception as e:
            results["meli"] = f"error: {str(e)}"
            logger.error(f"ETL failed for meli: {str(e)}")

    # One small run per model: each per-model EventBridge rule sends
    # {"source": "meli_target", "target": "<slug>"} (2 pages, its own parquet).
    if source == "meli_target":
        target = event.get("target")
        try:
            main_meli_target(target)
            results["meli_target"] = f"success ({target})"
            logger.info(f"ETL completed for meli_target {target}")
        except Exception as e:
            results["meli_target"] = f"error: {str(e)}"
            logger.error(f"ETL failed for meli_target {target}: {str(e)}")

    # Backfill / manual: run every target in one invocation.
    if source in ("meli_targets", "all"):
        try:
            main_meli_targets()
            results["meli_targets"] = "success"
            logger.info("ETL completed for meli_targets")
        except Exception as e:
            results["meli_targets"] = f"error: {str(e)}"
            logger.error(f"ETL failed for meli_targets: {str(e)}")

    if source in ("carroya", "all"):
        try:
            main_carroya()
            results["carroya"] = "success"
            logger.info("ETL completed for carroya")
        except Exception as e:
            results["carroya"] = f"error: {str(e)}"
            logger.error(f"ETL failed for carroya: {str(e)}")

    if source in ("usados_renting", "all"):
        try:
            main_usados_renting()
            results["usados_renting"] = "success"
            logger.info("ETL completed for usados_renting")
        except Exception as e:
            results["usados_renting"] = f"error: {str(e)}"
            logger.error(f"ETL failed for usados_renting: {str(e)}")

    if source in ("vendetunave", "all"):
        try:
            main_vendetunave()
            results["vendetunave"] = "success"
            logger.info("ETL completed for vendetunave")
        except Exception as e:
            results["vendetunave"] = f"error: {str(e)}"
            logger.error(f"ETL failed for vendetunave: {str(e)}")

    if source in ("autonal", "all"):
        try:
            main_autonal()
            results["autonal"] = "success"
            logger.info("ETL completed for autonal")
        except Exception as e:
            results["autonal"] = f"error: {str(e)}"
            logger.error(f"ETL failed for autonal: {str(e)}")

    if source in ("elpais", "all"):
        try:
            main_elpais()
            results["elpais"] = "success"
            logger.info("ETL completed for elpais")
        except Exception as e:
            results["elpais"] = f"error: {str(e)}"
            logger.error(f"ETL failed for elpais: {str(e)}")

    if source in ("autocosmos", "all"):
        try:
            main_autocosmos()
            results["autocosmos"] = "success"
            logger.info("ETL completed for autocosmos")
        except Exception as e:
            results["autocosmos"] = f"error: {str(e)}"
            logger.error(f"ETL failed for autocosmos: {str(e)}")

    if source in ("facebook", "all"):
        try:
            main_facebook()
            results["facebook"] = "success"
            logger.info("ETL completed for facebook")
        except Exception as e:
            results["facebook"] = f"error: {str(e)}"
            logger.error(f"ETL failed for facebook: {str(e)}")

    if source == "motor":
        try:
            main_motor()
            results["motor"] = "success"
            logger.info("ETL completed for motor")
        except Exception as e:
            results["motor"] = f"error: {str(e)}"
            logger.error(f"ETL failed for motor: {str(e)}")

    # Monthly. {"source": "fasecolda", "upload": false} downloads and compares without replacing the guide.
    if source == "fasecolda":
        try:
            results["fasecolda"] = f"success ({refresh_fasecolda(upload=event.get('upload', True))})"
            logger.info(f"ETL completed for fasecolda: {results['fasecolda']}")
        except Exception as e:
            results["fasecolda"] = f"error: {str(e)}"
            logger.error(f"ETL failed for fasecolda: {str(e)}")

    has_errors = any(v.startswith("error") for v in results.values())

    return {
        "statusCode": 500 if has_errors else 200,
        "body": results,
    }
