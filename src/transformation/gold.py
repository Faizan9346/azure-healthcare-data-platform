"""Gold: business-ready dimensions, facts and KPI aggregates, rebuilt deterministically from Silver
(overwrite => idempotent). Gold is NOT incremental in this MVP; that is stated in docs/decisions.md."""
from pyspark.sql import functions as F
from .. import delta_io, control
from ..common import lp


def S(spark, name):
    df = delta_io.read_delta(spark, lp("silver", name))
    if df is None:
        raise RuntimeError(f"silver/{name} missing - run silver first")
    return df


def build(spark, run_id, as_of=None):
    as_of_col = F.to_date(F.lit(as_of)) if as_of else F.current_date()
    pat, enc, prov, org = S(spark, "patients"), S(spark, "encounters"), S(spark, "providers"), S(spark, "organizations")
    obs, med = S(spark, "observations"), S(spark, "medications")

    dim_patient = pat.select(
        F.col("id").alias("patient_id"), "gender", "race", "ethnicity", "marital", "birthdate", "deathdate",
        F.col("deathdate").isNotNull().alias("is_deceased"),
        F.floor(F.months_between(F.coalesce(F.col("deathdate"), as_of_col), F.col("birthdate")) / 12).cast("int").alias("age"),
        "city", "state", "county", "zip", "income", "healthcare_expenses", "healthcare_coverage")
    dim_patient = dim_patient.withColumn("age_group", F.when(F.col("age") < 18, "0-17").when(F.col("age") < 35, "18-34")
                                         .when(F.col("age") < 50, "35-49").when(F.col("age") < 65, "50-64").otherwise("65+"))

    dim_provider = (prov.alias("p").join(org.alias("o"), F.col("p.organization") == F.col("o.id"), "left")
                    .select(F.col("p.id").alias("provider_id"), F.col("p.name").alias("provider_name"), "p.speciality",
                            F.col("p.gender").alias("provider_gender"), F.col("o.id").alias("organization_id"),
                            F.col("o.name").alias("organization_name"), F.col("p.city"), F.col("p.state")))

    fact_encounter = enc.select(
        F.col("id").alias("encounter_id"), F.col("patient").alias("patient_id"), F.col("provider").alias("provider_id"),
        F.col("organization").alias("organization_id"), F.col("encounterclass").alias("encounter_class"),
        F.col("code").alias("encounter_code"), F.col("description"), F.col("start").alias("start_ts"),
        F.col("stop").alias("stop_ts"), F.to_date("start").alias("encounter_date"),
        F.date_format("start", "yyyy-MM").alias("year_month"),
        ((F.unix_timestamp("stop") - F.unix_timestamp("start")) / 60).alias("duration_minutes"),
        "base_encounter_cost", "total_claim_cost", "payer_coverage",
        (F.col("total_claim_cost") - F.col("payer_coverage")).alias("patient_cost"),
        F.col("reasoncode").alias("reason_code"), F.col("reasondescription").alias("reason_description"))

    fact_observation = obs.select(
        F.col("record_key").alias("observation_id"), F.col("patient").alias("patient_id"),
        F.col("encounter").alias("encounter_id"), F.col("date").alias("observed_at"), "category",
        "code", "description", F.col("value").alias("value_raw"),
        F.expr("try_cast(value as double)").alias("value_numeric"), "units", "type")

    fact_medication = med.select(
        F.col("record_key").alias("medication_id"), F.col("patient").alias("patient_id"),
        F.col("encounter").alias("encounter_id"), F.col("start").alias("start_ts"), F.col("stop").alias("stop_ts"),
        F.col("stop").isNull().alias("is_active"), "code", "description", "base_cost", "payer_coverage",
        "dispenses", "totalcost", F.col("reasoncode").alias("reason_code"),
        F.col("reasondescription").alias("reason_description"))

    kpis = (fact_encounter.groupBy("year_month", "encounter_class")
            .agg(F.count("*").alias("encounter_count"), F.countDistinct("patient_id").alias("distinct_patients"),
                 F.round(F.sum("total_claim_cost"), 2).alias("total_claim_cost"),
                 F.round(F.avg("duration_minutes"), 1).alias("avg_duration_minutes")))

    outs = dict(dim_patient=dim_patient, dim_provider=dim_provider, fact_encounter=fact_encounter,
                fact_observation=fact_observation, fact_medication=fact_medication, healthcare_kpis=kpis)
    res = {}
    for name, df in outs.items():
        delta_io.write_delta(spark, df, lp("gold", name), mode="overwrite", schema_policy="overwrite")
        res[name] = delta_io.count(spark, lp("gold", name))
        control.log(spark, run_id, "gold", name, rows_out=res[name], detail="full rebuild from silver")
    return res
