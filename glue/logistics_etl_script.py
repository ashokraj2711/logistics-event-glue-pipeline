import boto3
import awswrangler as wr
import pandas as pd
from awsglue.utils import getResolvedOptions
import sys
import json

from botocore.exceptions import ClientError

#s3 client
s3 = boto3.client("s3")

#Extraction
args = getResolvedOptions(sys.argv,["source_path","target_path","rejected_path","curated_path","partition_params"])
source_path = args["source_path"]
target_path = args["target_path"]
rejected_path = args["rejected_path"]
curated_path = args["curated_path"]
partition_params = json.loads(args["partition_params"])
print("Extraction started ...")
shipments = wr.s3.read_csv(path=source_path)
print("Extraction completed")
#Cleaning
print("Cleaning Started...")
str_columns = [
    "hub_id","booking_date","dispatch_date","delivery_date","origin","destination","shipment_status","payment_method"
]

#standardizing strings
for column in str_columns:
    shipments[column] = shipments[column].astype("string")
    shipments[column] = shipments[column].str.strip()
shipments["origin"] = shipments["origin"].str.lower()
shipments["destination"] = shipments["destination"].str.lower()

#handling datatypes
shipments = shipments.replace(
    {
        "NaN": pd.NA,
        "NaT": pd.NA,
        "N/A": pd.NA,
        "nan": pd.NA,
        "Nil": pd.NA,
        "NIL": pd.NA,
        "NA": pd.NA,
        "none": pd.NA,
        "None": pd.NA,
        "NULL": pd.NA,
        "null": pd.NA,
        "": pd.NA
    }
)
shipments["shipment_id"] = shipments["shipment_id"].astype("Int64")
shipments["shipment_id"] = shipments["shipment_id"].astype("string")
shipments["booking_date"] = pd.to_datetime(shipments["booking_date"],errors="coerce")
shipments["dispatch_date"] = pd.to_datetime(shipments["dispatch_date"],errors="coerce")
shipments["delivery_date"] = pd.to_datetime(shipments["delivery_date"],errors="coerce")
shipments["weight_kg"] = pd.to_numeric(shipments["weight_kg"],errors="coerce")
shipments["shipping_cost"] = pd.to_numeric(shipments["shipping_cost"],errors="coerce")

print("cleaning completed")
#validating records
print("validation started...")
invalid_rows = (
    (shipments["shipment_id"].isna())
    | (shipments["hub_id"].isna())
    | (shipments["booking_date"].isna())
    | (shipments["dispatch_date"].isna())
    | (shipments["delivery_date"].isna())
    | (shipments["origin"].isna())
    | (shipments["destination"].isna())
    | ((shipments["weight_kg"].isna()) | (shipments["weight_kg"] <= 0))
    | ((shipments["shipping_cost"].isna()) | (shipments["shipping_cost"] <= 0))
    | (shipments["shipment_status"].isna())
    | (shipments["payment_method"].isna())
    | (
        (shipments.duplicated(subset=["shipment_id","hub_id"],keep="first"))
        & ((shipments["shipment_id"].notna()) & (shipments["hub_id"].notna()))
    )
)
valid_shipments = shipments[~(invalid_rows)].copy()
invalid_shipments = shipments[invalid_rows].copy()

#identifying duplicates
duplicate_mask = shipments[
    (shipments.duplicated(subset=["shipment_id","hub_id"],keep="first"))
    & ((shipments["shipment_id"].notna()) & (shipments["hub_id"].notna()))
].index.tolist()

#adding reasons to invalid data
if not invalid_shipments.empty:
    for row,record in invalid_shipments.iterrows():
        reasons = []
        if pd.isna(record["shipment_id"]):
            reasons.append("MISSING_SHIPMENT_ID")
        if pd.isna(record["hub_id"]):
            reasons.append("MISSING_HUB_ID")
        if pd.isna(record["booking_date"]):
            reasons.append("MISSING_BOOKING_DATE")
        if pd.isna(record["dispatch_date"]):
            reasons.append("MISSING_DISPATCH_DATE")
        if pd.isna(record["delivery_date"]):
            reasons.append("MISSING_DELIVERY_DATE")
        if pd.isna(record["origin"]):
            reasons.append("MISSING_ORIGIN")
        if pd.isna(record["destination"]):
            reasons.append("MISSING_DESTINATION")
        if pd.isna(record["weight_kg"]):
            reasons.append("MISSING_WEIGHT")
        elif record["weight_kg"] <= 0:
            reasons.append("INVALID_WEIGHT")
        if pd.isna(record["shipping_cost"]):
            reasons.append("MISSING_SHIPPING_COST")
        elif record["shipping_cost"] <= 0:
            reasons.append("INVALID_SHIPPING_COST")
        if pd.isna(record["shipment_status"]):
            reasons.append("MISSING_SHIPMENT_STATUS")
        if pd.isna(record["payment_method"]):
            reasons.append("MISSING_PAYMENT_METHOD")
        if row in duplicate_mask:
            reasons.append("DUPLICATE_RECORD")
        reason = ";".join(reasons)
        invalid_shipments.loc[row,"reason"] = reason
print("validation completed")


if not valid_shipments.empty:
    #transformation
    print("transformation started...")
    #deriving delivery duration
    valid_shipments["delivery_duration_days"] = (valid_shipments["delivery_date"] - valid_shipments["dispatch_date"]).dt.days
    #identifying delayed delivery
    valid_shipments["delayed_shipment"] = "No"
    valid_shipments.loc[
            (valid_shipments["delivery_duration_days"] > 3),
            "delayed_shipment"
    ] = "Yes"
    print("transformation completed")
#Loading

if not valid_shipments.empty:
    print("loading processed files started...")
    wr.s3.to_csv(
        path=target_path,
        df=valid_shipments,
        mode="overwrite",
        dataset=True,
        index=False
    )
print("loading processed files completed")
if not invalid_shipments.empty:
    print("loading rejected files started")
    wr.s3.to_csv(
        path=rejected_path,
        df=invalid_shipments,
        mode="overwrite",
        dataset=True,
        index=False
    )
print("loading rejected files completed")
#analytics
queries = {
    "total_number_of_shipments": """
        SELECT COUNT(*) AS total_number_of_shipments
        FROM shipments
        WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;'
    """,
    "shipments_based_on_status": """
        SELECT shipment_status,COUNT(*) AS total_number_of_shipments
        FROM shipments
        WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;'
        GROUP BY shipment_status
    """,
    "hub_with_highest_number_of_shipments": """
        WITH hubs_with_shipments AS (
            SELECT hub_id,COUNT(*) AS total_number_of_shipments
            FROM shipments
            WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;'
            GROUP BY hub_id
        ), ranked_hubs AS (
            SELECT *,RANK() OVER(ORDER BY total_number_of_shipments DESC) AS rnk
            FROM hubs_with_shipments
        )
        SELECT hub_id,total_number_of_shipments
        FROM ranked_hubs
        WHERE rnk = 1
    """,
    "average_delivery_duration": """
        SELECT AVG(delivery_duration_days) AS average_delivery_duration
        FROM shipments
        WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;'
    """,
    "destinations_with_highest_shipments": """
        WITH destinations_with_shipments AS (
            SELECT destination,COUNT(*) AS total_number_of_shipments
            FROM shipments
            WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;'
            GROUP BY destination
        ),ranked_shipments AS (
            SELECT *,RANK() OVER(ORDER BY total_number_of_shipments DESC) AS rnk
            FROM destinations_with_shipments
        )
        SELECT destination,total_number_of_shipments
        FROM ranked_shipments
        WHERE rnk = 1
    """,
    "percentage_of_successful_deliveries": """
        WITH successful_and_total_shipments AS (
            SELECT SUM(
                CASE
                    WHEN shipment_status = 'delivered' THEN 1
                    ELSE 0
                END
            ) AS successful_deliveries,COUNT(*) AS total_shipments
            FROM shipments
            WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;'
        )
        SELECT ((CAST(successful_deliveries AS DOUBLE)/(NULLIF(total_shipments,0)))*100) AS delivery_success_rate
        FROM successful_and_total_shipments
    """,
    "hub_with_highest_average_delivery_duration": """
        WITH hubs_with_average_delivery_duration AS (
            SELECT hub_id,AVG(delivery_duration_days) AS average_delivery_duration
            FROM shipments
            WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;'
            GROUP BY hub_id
        ),ranked_hubs AS (
            SELECT *,ROW_NUMBER() OVER(ORDER BY average_delivery_duration DESC) AS rnk
            FROM hubs_with_average_delivery_duration
        )
        SELECT hub_id,average_delivery_duration
        FROM ranked_hubs
        WHERE rnk = 1
    """,
    "total_shipping_revenue_of_each_hub": """
        SELECT hub_id,SUM(shipping_cost) AS total_shipping_revenue
        FROM shipments
        WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;'
        GROUP BY hub_id
        ORDER BY total_shipping_revenue DESC
    """,
    "destinations_have_the_highest_rate_of_deliveries":
    """
        WITH delayed_and_total_deliveries AS (
            SELECT destination,SUM(
                CASE
                    WHEN delayed_shipment = 'Yes' THEN 1
                    ELSE 0
                END
            ) AS delayed_deliveries,COUNT(*) AS total_deliveries
            FROM shipments
            WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;' AND shipment_status = 'delivered'
            GROUP BY destination
        ),destinations_with_rate AS (
            SELECT destination,((CAST(delayed_deliveries AS DOUBLE)/NULLIF(total_deliveries,0))*100) AS delay_rate
            FROM delayed_and_total_deliveries
        ),ranked_destinations AS (
            SELECT *,RANK() OVER(ORDER BY delay_rate DESC) AS rnk
            FROM destinations_with_rate
        )
        SELECT destination,delay_rate
        FROM ranked_destinations
        WHERE rnk = 1
    """,
    "average_shipping_cost_per_kilogram_for_each_hub": """
    WITH total_cost_and_weight AS (
        SELECT hub_id,SUM(shipping_cost) AS total_cost,SUM(weight_kg) AS total_weight
        FROM shipments
        WHERE year = ':year;' AND month = ':month;' AND day = ':day;' AND hour = ':hour;' AND minute = ':minute;'
        GROUP BY hub_id
    )
    SELECT hub_id,(total_cost/NULLIF(total_weight,0)) AS average_shipping_cost_per_kg
    FROM total_cost_and_weight
    """
}
if not valid_shipments.empty:
    try:
        wr.catalog.add_csv_partitions(
            database="ecommerce_db",
            table="shipments",
            partitions_values={
                f"{target_path}": [partition_params["year"],partition_params["month"],partition_params["day"],partition_params["hour"],partition_params["minute"]]
            },
            serde_parameters={"skip.header.line.count": "1"}
        )
    except ClientError as e:
        if e.response["Error"]["Code"] != "AlreadyExistsException":
            raise
    print("loading curated business reports started")
    for name,query in queries.items():
        try:
            df = wr.athena.read_sql_query(
                sql=query,
                database="ecommerce_db",
                s3_output="s3://logistics-event-glue-pipeline/results/",
                ctas_approach=False,
                params=partition_params,
                keep_files=False
            )
        except ClientError as e:
            print(f"query failed with error {e.response['Error']['Code']}: {e.response['Error']['Message']}")
        except Exception as e:
            print(f"query failed with error {e}")
        else:
            if df.empty:
                print(f"{name} report is empty")
            else:
                wr.s3.to_csv(
                    df=df,
                    path=f"{curated_path}{name}.csv",
                    index=False
                )
    print("loading curated business reports completed")
        