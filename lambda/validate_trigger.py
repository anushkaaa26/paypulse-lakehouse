import json
import os

import boto3

sfn = boto3.client("stepfunctions")
STEP_FUNCTION_ARN = os.environ.get("STEP_FUNCTION_ARN", "")


def handler(event, context):
    started = []
    for record in event.get("Records", []):
        body = json.loads(record["body"])
        for s3_rec in body.get("Records", []):
            bucket = s3_rec["s3"]["bucket"]["name"]
            key = s3_rec["s3"]["object"]["key"]
            size = s3_rec["s3"]["object"].get("size", 0)
            if size == 0:
                raise ValueError(f"Empty file detected: s3://{bucket}/{key}")
            resp = sfn.start_execution(
                stateMachineArn=STEP_FUNCTION_ARN,
                input=json.dumps({"bucket": bucket, "key": key, "size": size}),
            )
            started.append(resp["executionArn"])
    return {"statusCode": 200, "executions_started": len(started)}
