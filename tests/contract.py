"""Run the same AWS SDK tests against Weeny or a disposable AWS environment."""

import argparse
import datetime as dt
import json
import time
import uuid

import boto3
from botocore.exceptions import ClientError


def aws_client(service, endpoint, region):
    return boto3.client(service, endpoint_url=endpoint, region_name=region)


def one_time(delay=8):
    when = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=delay)
    return when.strftime("at(%Y-%m-%dT%H:%M:%S)")


def message_for(sqs, queue_url, text, timeout):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        response = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10,
                                       WaitTimeSeconds=2, MessageAttributeNames=["All"],
                                       MessageSystemAttributeNames=["All"], VisibilityTimeout=5)
        for message in response.get("Messages", []):
            if message["Body"] == text:
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
                return message
    raise AssertionError(f"no matching message within {timeout} seconds")


def missing(fn, message=None, **kwargs):
    try:
        fn(**kwargs)
    except ClientError as err:
        assert err.response["Error"]["Code"] == "ResourceNotFoundException", err
        if message:
            assert err.response["Error"]["Message"] == message, err
    else:
        raise AssertionError("resource should be missing")


def conflict(fn, message=None, **kwargs):
    try:
        fn(**kwargs)
    except ClientError as err:
        assert err.response["Error"]["Code"] == "ConflictException", err
        if message:
            assert err.response["Error"]["Message"] == message, err
    else:
        raise AssertionError("existing resource must conflict even with the same ClientToken")


def run(scheduler, sqs, role, queue_arn, queue_url, fifo_arn=None, fifo_url=None,
        timeout=140, timer_delay=12, weeny=False):
    default_group = scheduler.get_schedule_group(Name="default")
    assert default_group["Name"] == "default" and default_group["State"] == "ACTIVE"
    assert {"CreationDate", "LastModificationDate"}.isdisjoint(default_group)
    listed_default = scheduler.list_schedule_groups(NamePrefix="default")["ScheduleGroups"]
    default_listing = next(group for group in listed_default if group["Name"] == "default")
    assert {"CreationDate", "LastModificationDate"}.isdisjoint(default_listing)
    prefix = f"compat-{uuid.uuid4().hex[:12]}"
    group = f"{prefix}-group"
    later_group = f"{prefix}-second-group"
    arn = scheduler.create_schedule_group(Name=group, ClientToken=group,
                                           Tags=[{"Key": "source", "Value": "contract"}])["ScheduleGroupArn"]
    try:
        conflict(scheduler.create_schedule_group,
                 message=f"Schedule group {arn} was modified concurrently.",
                 Name=group, ClientToken=group,
                 Tags=[{"Key": "source", "Value": "contract"}])
        scheduler.create_schedule_group(Name=later_group)
        listed = [g["Name"] for page in scheduler.get_paginator("list_schedule_groups").paginate(
                  NamePrefix=prefix, PaginationConfig={"PageSize": 1}) for g in page["ScheduleGroups"]]
        assert set(listed) == {group, later_group}, listed
        named_group = scheduler.get_schedule_group(Name=group)
        assert named_group["Arn"] == arn
        assert {"CreationDate", "LastModificationDate"} <= named_group.keys()
        scheduler.tag_resource(ResourceArn=arn, Tags=[{"Key": "another key", "Value": "updated"}])
        assert {t["Key"] for t in scheduler.list_tags_for_resource(ResourceArn=arn)["Tags"]} == {"source", "another key"}
        scheduler.untag_resource(ResourceArn=arn, TagKeys=["source", "another key"])
        assert not scheduler.list_tags_for_resource(ResourceArn=arn).get("Tags")
        inputs = [("standard", queue_arn, queue_url)]
        if fifo_arn:
            inputs.append(("fifo", fifo_arn, fifo_url))

        for name, destination, url in inputs:
            text = json.dumps({"case": prefix, "target": name})
            target = {"Arn": destination, "RoleArn": role, "Input": text}
            if name == "fifo":
                target["SqsParameters"] = {"MessageGroupId": prefix}
            schedule = dict(Name=name, GroupName=group,
                            ScheduleExpression="rate(1 day)", State="DISABLED",
                            FlexibleTimeWindow={"Mode": "OFF"},
                            ScheduleExpressionTimezone="UTC", Target=target)
            scheduler.create_schedule(ClientToken=f"{prefix}-{name}", **schedule)
            conflict(scheduler.create_schedule, ClientToken=f"{prefix}-{name}", **schedule)
            stored = scheduler.get_schedule(Name=name, GroupName=group)
            assert stored["State"] == "DISABLED"
            assert stored["Target"]["RetryPolicy"] == {
                "MaximumEventAgeInSeconds": 86400, "MaximumRetryAttempts": 185,
            }
            if weeny:
                expired = dict(schedule, EndDate=dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=2))
                for operation, request in (
                    (scheduler.create_schedule, dict(expired, Name="expired-" + name)),
                    (scheduler.update_schedule, expired),
                ):
                    try:
                        operation(**request)
                    except ClientError as exc:
                        assert exc.response["Error"]["Code"] == "ValidationException"
                        assert exc.response["Error"]["Message"] == (
                            "The StartDate you specify must come before the EndDate."
                        )
                    else:
                        raise AssertionError("accepted a recurring schedule with a past EndDate")
                missing(scheduler.get_schedule, Name="expired-" + name, GroupName=group)
                assert "EndDate" not in scheduler.get_schedule(Name=name, GroupName=group)
            listed = scheduler.list_schedules(GroupName=group, NamePrefix=name, State="DISABLED")
            assert [item["Name"] for item in listed["Schedules"]] == [name]
            first_edit = dict(schedule, Description="first", ClientToken=f"{prefix}-{name}-edit")
            scheduler.update_schedule(**first_edit)
            scheduler.update_schedule(**dict(schedule, Description="second"))
            scheduler.update_schedule(**first_edit)
            assert scheduler.get_schedule(Name=name, GroupName=group)["Description"] == "first"
            schedule.update(State="ENABLED", ScheduleExpression=one_time(timer_delay))
            scheduler.update_schedule(**schedule)
            assert scheduler.get_schedule(Name=name, GroupName=group)["State"] == "ENABLED"
            message = message_for(sqs, url, text, timeout)
            if name == "fifo":
                assert message["Attributes"]["MessageGroupId"] == prefix
            if weeny:
                assert uuid.UUID(message["MessageAttributes"]["WeenyOccurrenceId"]["StringValue"])
            delete = dict(Name=name, GroupName=group, ClientToken=f"{prefix}-{name}-delete")
            scheduler.delete_schedule(**delete)
            missing(scheduler.delete_schedule, message=f"Schedule {name} does not exist.", **delete)
        # Deletion is observable and cascades to a schedule that remains in the group.
        scheduler.create_schedule(Name="cascade", GroupName=later_group,
            ScheduleExpression="rate(1 day)", State="DISABLED",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={"Arn": queue_arn, "RoleArn": role})
        scheduler.delete_schedule_group(Name=later_group)
        observed = False
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            try:
                group_state = scheduler.get_schedule_group(Name=later_group)["State"]
            except ClientError as err:
                assert err.response["Error"]["Code"] == "ResourceNotFoundException", err
                break
            assert group_state == "DELETING", group_state
            observed = True
            time.sleep(.1)
        else:
            raise AssertionError("schedule group deletion did not finish")
        if weeny:
            assert observed, "DELETING was not observable"
        missing_group = f"Schedule group {later_group} does not exist."
        missing(scheduler.get_schedule, message=missing_group, Name="cascade", GroupName=later_group)
        missing(scheduler.list_schedules, message=missing_group, GroupName=later_group)
        print(f"AWS SDK contract passed ({', '.join(item[0] for item in inputs)})", flush=True)
    finally:
        for name in (later_group, group):
            try:
                scheduler.delete_schedule_group(Name=name)
            except ClientError as error:
                if error.response["Error"]["Code"] != "ResourceNotFoundException":
                    raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scheduler-endpoint")
    parser.add_argument("--sqs-endpoint")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--role", required=True)
    parser.add_argument("--queue-arn", required=True)
    parser.add_argument("--queue-url", required=True)
    parser.add_argument("--fifo-arn")
    parser.add_argument("--fifo-url")
    parser.add_argument("--weeny", action="store_true")
    args = parser.parse_args()
    if bool(args.fifo_arn) != bool(args.fifo_url):
        parser.error("provide both FIFO values")
    if bool(args.scheduler_endpoint) != bool(args.sqs_endpoint):
        parser.error("provide both endpoint overrides, or neither for real AWS")
    run(aws_client("scheduler", args.scheduler_endpoint, args.region),
        aws_client("sqs", args.sqs_endpoint, args.region),
        args.role, args.queue_arn, args.queue_url, args.fifo_arn, args.fifo_url, weeny=args.weeny)


if __name__ == "__main__":
    main()
