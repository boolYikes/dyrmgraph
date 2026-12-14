import logging
import os

from ingest.libs.db_utils import create_table, get_conn, insert_record
from ingest.libs.gdelt_utils import pickle_and_dump

from .check_latest import run_check_latest

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def main():
    logger.info("Checking if the latest GDELT manifest file is uploaded...")
    with get_conn() as cur:  # All must succeed or rollback
        create_table(cur)
        result = run_check_latest(cur)
        result["run_id"] = os.environ["RUN_ID"]
        insert_record(cur, result)
        result_path = os.path.join(os.environ["XCOM_OUT"], "result.json")
        result_temp = result_path + ".tmp"
        try:
            pickle_and_dump(result, result_temp)
            os.replace(result_temp, result_path)  # atomic pickle
        except Exception as e:
            logger.error(f"Error occurred while pickling and dumping result: {e}")
            raise ValueError(f"Failed to pickle and dump result: {e}")


if __name__ == "__main__":
    main()
