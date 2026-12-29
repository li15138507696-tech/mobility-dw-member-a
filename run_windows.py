"""Native Windows Spark compute; use device-local Arrow I/O when winutils isn't configured."""
import os,runpy,sys
from pathlib import Path
import ods_dwd.common as core
from ods_dwd import windows_io as io
core.load,core.put,core.write_empty_for_missing=io.load,io.put,io.empty
root=Path(__file__).resolve().parent
jobs={"generate":"data_gen/generate_data.py","ingest":"ods_dwd/ods_ingest.py","etl":"ods_dwd/dwd_order_etl.py","all":"run.py"}
job=sys.argv.pop(1) if len(sys.argv)>1 and sys.argv[1] in jobs else "all"
runpy.run_path(str(root/jobs[job]),run_name="__main__")
