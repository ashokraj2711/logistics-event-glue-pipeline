import boto3
import json

#glue client
glue = boto3.client("glue")
#s3 client
s3 = boto3.client("s3")
#timestamp details
def get_s3_partition(bucket,key):
    meta = s3.head_object(
        Bucket=bucket,
        Key=key
    )
    ts = meta["LastModified"]
    return {
        "year": f"{ts.year}",
        "month": f"{ts.month:02d}",
        "day": f"{ts.day:02d}",
        "hour": f"{ts.hour:02d}",
        "minute": f"{ts.minute:02d}"
    }
def lambda_handler(event,context):
    source_path = f"s3://{event['bucket']}/{event['key']}"
    partitions = get_s3_partition(event["bucket"],event["key"])
    partition = f"year={partitions['year']}/month={partitions['month']}/day={partitions['day']}/hour={partitions['hour']}/minute={partitions['minute']}/"
    response = glue.start_job_run(
        JobName="logistics_etl_job",
        Arguments={
            "--source_path": source_path,
            "--target_path": f"s3://{event['bucket']}/processed/shipments/{partition}",
            "--rejected_path": f"s3://{event['bucket']}/rejected/shipments/{partition}",
            "--curated_path": f"s3://{event['bucket']}/curated/shipments_reports/{partition}",
            "--partition_params": json.dumps({"year":partitions["year"],"month":partitions["month"],"day":partitions["day"],"hour":partitions["hour"],"minute":partitions["minute"]})
        }
    )
    return {
        "StatusCode": 200,
        "JobRunId": response["JobRunId"]
    }
