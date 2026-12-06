#!/usr/bin/env python3
"""Read and safely update the DynamoDB primary-site lease."""

import argparse
import json
import sys
import time
from urllib.parse import urlparse


class ConditionFailed(Exception):
    """A conditional DynamoDB write did not match the current lease."""


class EndpointError(Exception):
    """A DynamoDB request failed before a conditional result was returned."""


def _read_item(table, key):
    response = table.get_item(Key=key, ConsistentRead=True)
    return response.get("Item")


def _decode(item):
    return {
        "holder": item.get("holder", {}).get("S", ""),
        "epoch": int(item.get("epoch", {}).get("N", "0")),
        "expires_at": int(float(item.get("expires_at", {}).get("N", "0"))),
    }


def get(table, key):
    item = _read_item(table, key)
    if item is None:
        return {"exists": False, "holder": "", "epoch": 0, "expires_at": 0}
    return {"exists": True, **_decode(item)}


def takeover(table, key, holder, ttl, margin, wait, now=time.time, sleep=time.sleep):
    deadline = now() + wait
    while True:
        item = _read_item(table, key)
        if item is None:
            try:
                table.update_item(
                    Key=key,
                    UpdateExpression="SET holder = :new, expires_at = :exp ADD epoch :one",
                    ConditionExpression=f"attribute_not_exists({next(iter(key))})",
                    ExpressionAttributeValues={
                        ":new": {"S": holder},
                        ":exp": {"N": str(int(now()) + ttl)},
                        ":one": {"N": "1"},
                    },
                )
            except ConditionFailed:
                if now() >= deadline:
                    raise
                sleep(1)
                continue
            return {
                "holder": holder,
                "epoch": 1,
                "previous_holder": None,
                "at": now(),
            }

        current = _decode(item)
        previous_holder = current["holder"]
        if previous_holder == holder:
            return {
                "holder": holder,
                "epoch": current["epoch"],
                "previous_holder": previous_holder,
                "at": now(),
            }

        if current["expires_at"] + margin <= now():
            try:
                table.update_item(
                    Key=key,
                    UpdateExpression="SET holder = :new, expires_at = :exp ADD epoch :one",
                    ConditionExpression="holder = :old AND epoch = :oe AND expires_at = :ox",
                    ExpressionAttributeValues={
                        ":new": {"S": holder},
                        ":exp": {"N": str(int(now()) + ttl)},
                        ":one": {"N": "1"},
                        ":old": {"S": previous_holder},
                        ":oe": {"N": str(current["epoch"])},
                        ":ox": {"N": str(current["expires_at"])},
                    },
                )
            except ConditionFailed:
                if now() >= deadline:
                    raise
                sleep(1)
                continue
            return {
                "holder": holder,
                "epoch": current["epoch"] + 1,
                "previous_holder": previous_holder,
                "at": now(),
            }

        if now() >= deadline:
            raise ConditionFailed("lease has not expired")
        sleep(1)


def realign(table, key, holder, frm, to):
    if to <= frm:
        raise ValueError("target epoch must be greater than source epoch")
    table.update_item(
        Key=key,
        UpdateExpression="SET epoch = :to",
        ConditionExpression="holder = :h AND epoch = :from",
        ExpressionAttributeValues={
            ":to": {"N": str(to)},
            ":from": {"N": str(frm)},
            ":h": {"S": holder},
        },
    )
    return {"holder": holder, "epoch": to}


def _endpoint_host(endpoint):
    if not endpoint:
        return ""
    candidate = endpoint if "://" in endpoint else f"//{endpoint}"
    return (urlparse(candidate).hostname or "").lower()


def _validate_drill_endpoint(endpoint):
    if _endpoint_host(endpoint) not in {"127.0.0.1", "localhost", "dynamodb-local"}:
        raise ValueError("drill-recreate requires a local DynamoDB endpoint")


def drill_recreate(table, key, holder, epoch, endpoint):
    _validate_drill_endpoint(endpoint)
    table.put_item(
        Item={
            **key,
            "holder": {"S": holder},
            "epoch": {"N": str(epoch)},
            "expires_at": {"N": "0"},
        }
    )
    return {"holder": holder, "epoch": epoch, "expires_at": 0}


def client(endpoint, region, table_name):
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError

    dynamodb = boto3.client(
        "dynamodb",
        endpoint_url=endpoint or None,
        region_name=region,
    )

    class BoundTable:
        def _call(self, method, **kwargs):
            try:
                return getattr(dynamodb, method)(TableName=table_name, **kwargs)
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                    raise ConditionFailed(str(exc)) from exc
                raise EndpointError(str(exc)) from exc
            except BotoCoreError as exc:
                raise EndpointError(str(exc)) from exc

        def get_item(self, **kwargs):
            return self._call("get_item", **kwargs)

        def update_item(self, **kwargs):
            return self._call("update_item", **kwargs)

        def put_item(self, **kwargs):
            return self._call("put_item", **kwargs)

    return BoundTable()


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", default="")
    parser.add_argument("--region", default="ap-northeast-2")
    parser.add_argument("--table", required=True)
    parser.add_argument("--key-name", default="lease_id")
    parser.add_argument("--key-value", default="db-primary")
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("get")

    acquire = commands.add_parser("takeover")
    acquire.add_argument("--holder", required=True)
    acquire.add_argument("--ttl", type=int, default=15)
    acquire.add_argument("--margin", type=int, default=2)
    acquire.add_argument("--wait", type=int, default=30)

    align = commands.add_parser("realign")
    align.add_argument("--holder", required=True)
    align.add_argument("--from", dest="frm", type=int, required=True)
    align.add_argument("--to", type=int, required=True)

    recreate = commands.add_parser("drill-recreate")
    recreate.add_argument("--holder", required=True)
    recreate.add_argument("--epoch", type=int, required=True)
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    key = {args.key_name: {"S": args.key_value}}
    try:
        if args.command == "drill-recreate":
            _validate_drill_endpoint(args.endpoint)
        table = client(args.endpoint, args.region, args.table)
        if args.command == "get":
            result = get(table, key)
        elif args.command == "takeover":
            result = takeover(table, key, args.holder, args.ttl, args.margin, args.wait)
        elif args.command == "realign":
            result = realign(table, key, args.holder, args.frm, args.to)
        else:
            result = drill_recreate(table, key, args.holder, args.epoch, args.endpoint)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except ConditionFailed as exc:
        print(str(exc), file=sys.stderr)
        return 3
    except EndpointError as exc:
        print(str(exc), file=sys.stderr)
        return 4
    print(json.dumps(result, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
