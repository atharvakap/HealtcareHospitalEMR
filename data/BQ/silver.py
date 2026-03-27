from pyspark.sql.functions import *
from delta.tables import DeltaTable


# Departments table
dept_ha = spark.read.csv("HealthcareHospitalEMR.bronze_dataset.departments_ha")
dept_hb = spark.read.csv("HealthcareHospitalEMR.bronze_dataset.departments_hb")

dept_df = dept_ha.withColumn("datasource", lit("hosa")).unionByName(dept_hb.withColumn("datasource", lit("hosb")))

dept_silver = dept_df.select(
    concat(col("deptid"), lit("-"), col("datasource")).alias("Dept_Id"),
    col("deptid").alias("SRC_Dept_Id"),
    col("Name"),
    col("datasource"),
    when(col("deptid").isNull() | col("Name").isNull(), True).otherwise(False).alias("is_quarantined")
).dropDuplicates()

dept_silver.write.mode("overwrite").format("delta").save("HealthcareHospitalEMR.silver_dataset.departments")


# Providers table
dept_ha = spark.read.csv("HealthcareHospitalEMR.bronze_dataset.providers_ha")
dept_hb = spark.read.csv("HealthcareHospitalEMR.bronze_dataset.providers_hb")

dept_df = dept_ha.withColumn("datasource", lit("hosa")).unionByName(dept_hb.withColumn("datasource", lit("hosb")))

dept_silver = dept_df.select(
    "ProviderID", "FirstName", "LastName", "Speacialization", "DeptID",
    col("NPI").cast("long").alias("NPI"),
    when(col("ProviderID").isNull() | col("DeptID").isNull(), True).otherwise(False).alias("is_quarantined")
).dropDuplicates()


# SCD2 merge function
def scd2_merge(source_df, target_path, key_col, compare_cols):
    if DeltaTable.isDeltaTable(spark, target_path):
        delta_table = DeltaTable.forPath(spark, target_path)
        merge_condition = f"target.{key_col} = source.{key_col} AND target.is_current = true"
        change_condition = " OR ".join([f"target.{c} <> source.{c}" for c in compare_cols])
        delta_table.alias("target").merge(
            source_df.alias("source"),
            merge_condition
        ).whenMatchedUpdate(
            condition = change_condition,
            set = {
                "is_current": "false",
                "modified_date": "current_timestamp()"
            }
        ). whenNotMatchedInsertAll().execute()
    
    else:
        source_df.withColumn("is_current", lit(True)) \
            .withColumn("inserted_date", current_timestamp()) \
            .withColumn("modified_date", current_timestamp()) \
            .write.format("delta").mode("overwrite").save(target_path)


# Patients table
pat_ha = spark.read.csv("HealthcareHospitalEMR.bronze_dataset.patients_ha").select(
    col("PatientID").alias("SRC_PatiendID"),
    "FirstName", "LastName", "MiddleName", "SSN", "PhoneNumber", "Gender", "DOB", "Address", "ModifiedDate"
).withColumn("datasource", lit("hosa"))

pat_hb = spark.read.csv("HealthcareHospitalEMR.bronze_dataset.patients_hb").select(
    col("ID").alias("SRC_PatiendID"),
    col("F_Name").alias("FirstName"),
    col("L_Name").alias("LastName"),
    col("M_Name").alias("MiddleName"),
    "SSN", "PhoneNumber", "Gender", "DOB", "Address", "ModifiedDate"
).withColumn("datasource", lit("hosb"))

pat_df = pat_ha.unionByName(pat_hb)

pat_qc = pat_df.select(
    concat(col("SRC_PatientID"), lit("-"), col("datasource")).alias("Patient_Key"),
    "*",
    col("ModifiedDate").alias("SRC_ModifiedDate"),
    when(
        col("SRC_PatientID").isNull() |
        col("DOB").isNull() |
        col("FirstName").isNull() |
        (lower(col("FirstName")) == "null"),
        True
    ).otherwise(False).alias("is_quarantined")
).drop("ModifiedDate")

scd2_merge(
    pat_qc,
    "HealthcareHospitalEMR.silver_dataset.patients",
    "Patient_Key",
    ["FirstName","LastName","MiddleName","SSN","PhoneNumber","Gender","DOB","Address","SRC_ModifiedDate","datasource","is_quarantined"]
)


# Transactions table
txn_ha = spark.read.parquet("HealthcareHospitalEMR.bronze_dataset.transactions_ha").withColumn("datasource", lit("hosa"))
txn_hb = spark.read.parquet("HealthcareHospitalEMR.bronze_dataset.transactions_hb").withColumn("datasource", lit("hosb"))

txn_df = txn_ha.unionByName(txn_hb)

txn_qc = txn_df.select(
    concat(col("TransactionID"), lit("-"), col("datasource")).alias("Transaction_Key"),
    col("TransactionID").alias("SRC_TransactionID"),
    "*",
    col("InsertDate").alias("SRC_InsertDate"),
    col("ModifiedDate").alias("SRC_ModifiedDate"),
    when(
        col("EncounterID").isNull() |
        col("PatientID").isNull() |
        col("TransactionID").isNull() |
        col("VisitDate").isNull(),
        True
    ).otherwise(False).alias("is_quarantined")
).drop("InsertDate","ModifiedDate")

scd2_merge(
    txn_qc,
    "HealthcareHospitalEMR.silver_dataset.transactions",
    "Transaction_Key",
    [c for c in txn_qc.columns if c not in ["Transaction_Key","inserted_date","modified_date","is_current"]]
)


# Encounters table
enc_ha = spark.read.parquet("HealthcareHospitalEMR.bronze_dataset.encounters_ha").withColumn("datasource", lit("hosa"))
enc_hb = spark.read.parquet("HealthcareHospitalEMR.bronze_dataset.encounters_hb").withColumn("datasource", lit("hosb"))

enc_df = enc_ha.unionByName(enc_hb)

enc_qc = enc_df.select(
    concat(col("EncounterID"), lit("-"), col("datasource")).alias("Encounter_Key"),
    col("EncounterID").alias("SRC_EncounterID"),
    "*",
    col("ModifiedDate").alias("SRC_ModifiedDate"),
    when(
        col("SRC_EncounterID").isNull() |
        col("PatientID").isNull() |
        col("EncounterDate").isNull() |
        (lower(col("EncounterType")) == "null"),
        True
    ).otherwise(False).alias("is_quarantined")
).drop("ModifiedDate")

scd2_merge(
    enc_qc,
    "HealthcareHospitalEMR.silver_dataset.encounters",
    "Encounter_Key",
    ["PatientID","ProviderID","DepartmentID","EncounterDate","EncounterType","ProcedureCode","SRC_ModifiedDate","datasource","is_quarantined"]
)


# Claims table
claims_df = spark.read.parquet("HealthcareHospitalEMR.bronze_dataset.claims").withColumn("datasource", lit("hosa"))

claims_qc = claims_df.select(
    concat(col("ClaimID"), lit("-"), col("datasource")).alias("Claim_Key"),
    col("ClaimID").alias("SRC_ClaimID"),
    "*",
    col("InsertDate").alias("SRC_InsertDate"),
    col("ModifiedDate").alias("SRC_ModifiedDate"),
    when(
        col("SRC_ClaimID").isNull() |
        col("PatientID").isNull() |
        col("TransactionID").isNull() |
        (lower(col("ClaimStatus")) == "null"),
        True
    ).otherwise(False).alias("is_quarantined")
).drop("InsertDate","ModifiedDate")

scd2_merge(
    claims_qc,
    "HealthcareHospitalEMR.silver_dataset.claims",
    "Claim_Key",
    [c for c in claims_qc.columns if c not in ["Claim_Key","inserted_date","modified_date","is_current"]]
)


# CPT Codes table
cpt_df = spark.read.parquet("HealthcareHospitalEMR.bronze_dataset.cpt_codes").withColumn("datasource", lit("hosa"))

cpt_qc = cpt_df.select(
    concat(col("cpt_codes"), lit("-"), col("datasource")).alias("CP_Code_Key"),
    "*",
    when(
        col("cpt_codes").isNull() |
        (lower(col("code_status")) == "null"),
        True
    ).otherwise(False).alias("is_quarantined")
)

scd2_merge(
    cpt_qc,
    "HealthcareHospitalEMR.silver_dataset.cpt_codes",
    "CP_Code_Key",
    ["procedure_code_category","cpt_codes","procedure_code_descriptions","code_status","datasource","is_quarantined"]
)