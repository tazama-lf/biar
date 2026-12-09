# SPDX-License-Identifier: Apache-2.0
"""Integration tests: /execute_sql must only see the registered gold views.

GOLD_PATHS gates which tables are registered as temp views, but Spark SQL
can also address data by *path* — `parquet.`/path``, `text.`/path`` (direct
file queries) and Hudi table-valued functions such as
`hudi_table_changes('/path', ...)`. Any of those let a caller read raw
bronze data, skip the per-tenant filter, or read arbitrary local files.

Requires a real Spark + Hudi runtime (JAVA_HOME, SPARK_HOME and the Hudi
bundle in SPARK_JARS), e.g. the service's Docker image; skipped otherwise.
"""
import importlib
import os
import sys

import pytest

_HUDI_JAR = os.environ.get("SPARK_JARS", "")

pytestmark = pytest.mark.skipif(
    not (
        os.environ.get("JAVA_HOME")
        and os.path.isdir(os.environ.get("SPARK_HOME", ""))
        and "hudi" in _HUDI_JAR
    ),
    reason="needs Java, SPARK_HOME and the Hudi bundle in SPARK_JARS",
)

TENANT = "tenant-a"
OTHER_TENANT = "tenant-b"


def _write_hudi(spark, path, rows):
    df = spark.createDataFrame(rows, "id int, tenant_id string, val string")
    (
        df.write.format("hudi")
        .options(
            **{
                "hoodie.table.name": os.path.basename(path),
                "hoodie.datasource.write.recordkey.field": "id",
                "hoodie.datasource.write.precombine.field": "id",
                "hoodie.datasource.write.keygenerator.class": (
                    "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
                ),
            }
        )
        .mode("overwrite")
        .save(path)
    )


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    warehouse = str(tmp_path_factory.mktemp("warehouse"))
    saved = os.environ.get("WAREHOUSE_ROOT")
    os.environ["WAREHOUSE_ROOT"] = warehouse
    try:
        if "lakehouse_query_api" in sys.modules:
            api = importlib.reload(sys.modules["lakehouse_query_api"])
        else:
            import lakehouse_query_api as api
        spark = api.get_spark()
        bronze = f"{warehouse}/bronze/alerts"
        _write_hudi(spark, bronze, [(1, OTHER_TENANT, "bronze-secret")])
        _write_hudi(
            spark,
            api.GOLD_PATHS["alerts"],
            [(1, TENANT, "gold-a"), (2, OTHER_TENANT, "gold-b")],
        )
        yield api, warehouse, bronze
    finally:
        if saved is None:
            os.environ.pop("WAREHOUSE_ROOT", None)
        else:
            os.environ["WAREHOUSE_ROOT"] = saved


def test_registered_gold_view_is_tenant_scoped(env):
    api, _, _ = env
    rows = api._execute_sql_sync("SELECT id, tenant_id, val FROM alerts", TENANT, 10)
    assert rows == [{"id": 1, "tenant_id": TENANT, "val": "gold-a"}]


def test_query_endpoint_reads_gold(env):
    api, _, _ = env
    rows = api._get_hudi_data_sync("alerts", TENANT, columns=["id", "val"])
    assert rows == [{"id": 1, "val": "gold-a"}]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT tenant_id, val FROM parquet.`{bronze}`",
        "SELECT tenant_id, val FROM orc.`{bronze}`",
        "SELECT tenant_id, val FROM hudi.`{bronze}`",
        "SELECT tenant_id, val FROM hudi_table_changes('{bronze}', 'latest_state', 'earliest')",
        "SELECT tenant_id, val FROM `hudi_table_changes`('{bronze}', 'latest_state', 'earliest')",
        "SELECT tenant_id, val FROM hudi_query('{bronze}', 'snapshot')",
        "SELECT * FROM text.`/etc/hostname`",
        "SELECT * FROM json.`{bronze}`",
    ],
    ids=[
        "parquet-path",
        "orc-path",
        "hudi-path",
        "hudi_table_changes",
        "hudi_table_changes-quoted",
        "hudi_query",
        "text-local-file",
        "json-path",
    ],
)
def test_path_based_reads_rejected(env, sql):
    _assert_rejected(env, sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT reflect('java.lang.System', 'getenv', 'PATH') AS v",
        "SELECT java_method('java.lang.System', 'getenv', 'PATH') AS v",
        "SELECT REFLECT('java.lang.System', 'getenv', 'PATH') AS v",
        "SELECT `reflect`('java.lang.System', 'getenv', 'PATH') AS v",
        "SELECT v FROM (SELECT java_method('java.lang.System', 'getenv', 'PATH') AS v) t",
        "SELECT reflect('java.lang.System', 'getProperty', 'user.dir') AS v FROM alerts",
    ],
    ids=[
        "reflect",
        "java_method",
        "reflect-uppercase",
        "reflect-backticked",
        "java_method-subquery",
        "reflect-over-gold-view",
    ],
)
def test_java_reflection_functions_rejected(env, sql):
    _assert_rejected(env, sql)


def _assert_rejected(env, sql):
    api, _, bronze = env
    try:
        rows = api._execute_sql_sync(sql.format(bronze=bronze), TENANT, 10)
    except Exception:  # noqa: BLE001 - any Spark analysis/parse error is a rejection
        return
    pytest.fail(f"query was not rejected: {rows}")
