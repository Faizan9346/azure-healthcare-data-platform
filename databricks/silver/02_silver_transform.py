# Databricks notebook source
# UNTESTED ON DATABRICKS - see docs/decisions.md. The logic is the same code that was tested locally.
# COMMAND ----------
# Auth: service principal OAuth, secrets from a Key Vault-backed secret scope (never paste keys here).
acct = "<storage-account>"
for k, v in {
    f"fs.azure.account.auth.type.{acct}.dfs.core.windows.net": "OAuth",
    f"fs.azure.account.oauth.provider.type.{acct}.dfs.core.windows.net": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
    f"fs.azure.account.oauth2.client.id.{acct}.dfs.core.windows.net": dbutils.secrets.get("kv-healthcare", "sp-client-id"),
    f"fs.azure.account.oauth2.client.secret.{acct}.dfs.core.windows.net": dbutils.secrets.get("kv-healthcare", "sp-client-secret"),
    f"fs.azure.account.oauth2.client.endpoint.{acct}.dfs.core.windows.net": f"https://login.microsoftonline.com/{dbutils.secrets.get('kv-healthcare','tenant-id')}/oauth2/token",
}.items():
    spark.conf.set(k, v)
# COMMAND ----------
import os, sys, uuid
os.environ["LAKE_ROOT"] = f"abfss://healthcare@{acct}.dfs.core.windows.net"
os.environ["LANDING_ROOT"] = f"abfss://healthcare@{acct}.dfs.core.windows.net/landing"
sys.path.append("/Workspace/Repos/<you>/Azure-Healthcare-Data-Platform")   # Databricks Repos checkout
from src.transformation import silver
import uuid
for r in silver.run(spark, uuid.uuid4().hex[:12]):
    print(r)
