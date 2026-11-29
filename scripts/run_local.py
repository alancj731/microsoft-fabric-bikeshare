"""Run a notebook from notebooks/ on a local Spark + Delta (approximates Fabric Runtime 1.3).

Fabric-only pieces are emulated: the default lakehouse is .localtest/lake/Files, `lh_bronze` is a
local Hive database, `%run nb_x` executes notebooks/nb_x.py, and display() prints the DataFrame.

usage (needs uv and a JDK 17):
  JAVA_HOME=/path/to/jdk17 uv run --python 3.11 --with pyspark==3.5.3 --with delta-spark==3.2.1 \
      --with pandas --with pyarrow --with requests python scripts/run_local.py nb_01_setup_config
  ... python scripts/run_local.py nb_10_ingest_trips "max_months=1"   # override parameters
"""
import os, sys, re, pathlib, ast

repo = str(pathlib.Path(__file__).resolve().parent.parent)
lake = str(pathlib.Path(repo, ".localtest", "lake"))
name, *overrides = sys.argv[1:]
files = pathlib.Path(lake, "Files"); files.mkdir(parents=True, exist_ok=True)
os.environ["BIKESHARE_FILES_ROOT"] = str(files)
os.environ["BIKESHARE_SPARK_FILES_ROOT"] = "file://" + str(files)

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = (SparkSession.builder.master("local[4]").appName("nbtest")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
           .config("spark.sql.warehouse.dir", str(pathlib.Path(lake, "warehouse")))
           .config("javax.jdo.option.ConnectionURL", f"jdbc:derby:;databaseName={lake}/metastore_db;create=true")
           .config("spark.driver.memory", "4g")
           .enableHiveSupport())
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.sql("CREATE DATABASE IF NOT EXISTS lh_bronze")

def display(df):
    df.show(truncate=60)

MARKER = re.compile(r"^# %%\s*(?:\[(\w+)\])?\s*$")
def cells(path):
    out, kind, buf = [], None, []
    for line in pathlib.Path(path).read_text().splitlines():
        m = MARKER.match(line)
        if m:
            if kind: out.append((kind, "\n".join(buf)))
            kind, buf = m.group(1) or "code", []
        else:
            buf.append(line)
    if kind: out.append((kind, "\n".join(buf)))
    return out

g = {"spark": spark, "display": display, "__name__": "__nb__"}
def run(nb, params=None):
    for kind, src in cells(nb if nb.endswith(".py") else pathlib.Path(repo, "notebooks", nb + ".py")):
        if kind == "markdown":
            continue
        m = re.match(r"^\s*%run\s+(\S+)\s*$", src.strip())
        if m:
            run(m.group(1)); continue
        exec(compile(src, nb, "exec"), g)
        if kind == "parameters" and params:
            for k, v in params.items():
                g[k] = ast.literal_eval(v)

run(name, dict(o.split("=", 1) for o in overrides))
