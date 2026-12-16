"""
BloodBridge: Optimizing Blood Resources Using AWS EC2, DynamoDB, and IAM Integration.

Single-file Flask web application using Amazon DynamoDB (via Boto3 + EC2 IAM Instance Profile)
and optional Amazon SNS fan-out for emergency blood alerts.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
import logging
import os
import re
import secrets
from typing import Any, Callable
import uuid

import boto3
from boto3.dynamodb.conditions import Key
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
import click
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash, generate_password_hash

# Load .env explicitly if present; Flask/Gunicorn do not load .env automatically unless configured.
load_dotenv()

# ---------------------------------------------------------------------------
# Constants & Configuration
# ---------------------------------------------------------------------------

BLOOD_GROUPS = ["A+", "A-", "B+", "B-", "AB+", "AB-", "O+", "O-"]

# Compatible red-blood-cell donor groups for each recipient blood group
COMPATIBLE_DONORS: dict[str, list[str]] = {
    "O-": ["O-"],
    "O+": ["O-", "O+"],
    "A-": ["O-", "A-"],
    "A+": ["O-", "O+", "A-", "A+"],
    "B-": ["O-", "B-"],
    "B+": ["O-", "O+", "B-", "B+"],
    "AB-": ["O-", "A-", "B-", "AB-"],
    "AB+": ["O-", "O+", "A-", "A+", "B-", "B+", "AB-", "AB+"],
}

DONATION_CENTERS = [
    "BloodBridge Central Hub",
    "Metro General Hospital Blood Bank",
    "Eastside Community Trauma Center",
    "Northgate Regional Medical Center",
]

TIME_SLOTS = [
    "08:30 AM - 09:30 AM",
    "10:00 AM - 11:00 AM",
    "11:30 AM - 12:30 PM",
    "02:00 PM - 03:00 PM",
    "04:00 PM - 05:00 PM",
]

DEFAULT_THRESHOLDS: dict[str, int] = {
    "O-": 12,
    "O+": 15,
    "A+": 12,
    "A-": 8,
    "B+": 10,
    "B-": 6,
    "AB+": 6,
    "AB-": 5,
}

EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("bloodbridge")


def utc_now_iso() -> str:
    """Return an ISO-8601 UTC timestamp."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def clean_str(value: Any, max_len: int = 400) -> str:
    """Trim and bound string inputs safely."""
    return str(value or "").strip()[:max_len]


def parse_bounded_int(value: Any, default: int, minimum: int, maximum: int) -> int:
    """Parse an integer bounded within [minimum, maximum]."""
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(minimum, min(maximum, parsed))


def from_dynamo(value: Any) -> Any:
    """Recursively convert DynamoDB Decimal values to standard int/float."""
    if isinstance(value, list):
        return [from_dynamo(item) for item in value]
    if isinstance(value, dict):
        return {k: from_dynamo(v) for k, v in value.items()}
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    return value


class StorageError(RuntimeError):
    """Domain error raised when AWS DynamoDB cannot complete an operation."""


# ---------------------------------------------------------------------------
# AWS DynamoDB & Optional SNS Integration Layer
# ---------------------------------------------------------------------------


class BloodBridgeAWSStore:
    """Amazon DynamoDB persistence and optional Amazon SNS integration via Boto3."""

    def __init__(self) -> None:
        self.region = os.environ.get("AWS_REGION", "us-east-1").strip() or "us-east-1"
        self.prefix = os.environ.get("DYNAMODB_TABLE_PREFIX", "bloodbridge").strip() or "bloodbridge"
        self.project_tag = os.environ.get("PROJECT_TAG", "BloodBridge").strip() or "BloodBridge"
        self.endpoint_url = os.environ.get("DYNAMODB_ENDPOINT_URL", "").strip() or None
        self.sns_topic_arn = os.environ.get("SNS_TOPIC_ARN", "").strip() or None

        self.table_names = {
            "users": f"{self.prefix}_users",
            "inventory": f"{self.prefix}_inventory",
            "requests": f"{self.prefix}_requests",
            "schedules": f"{self.prefix}_schedules",
            "notifications": f"{self.prefix}_notifications",
        }
        self._serializer = TypeSerializer()
        self._ddb_resource = None
        self._ddb_client = None
        self._sns_client = None

    def _get_resource(self):
        if self._ddb_resource is None:
            kwargs: dict[str, Any] = {"region_name": self.region}
            if self.endpoint_url:
                kwargs["endpoint_url"] = self.endpoint_url
            # Boto3 uses the EC2 IAM Instance Profile automatically when no static keys exist.
            self._ddb_resource = boto3.resource("dynamodb", **kwargs)
        return self._ddb_resource

    def _get_client(self):
        if self._ddb_client is None:
            self._ddb_client = self._get_resource().meta.client
        return self._ddb_client

    def _get_sns(self):
        if self._sns_client is None and self.sns_topic_arn:
            self._sns_client = boto3.client("sns", region_name=self.region)
        return self._sns_client

    def _table(self, key: str):
        return self._get_resource().Table(self.table_names[key])

    def _serialize_item(self, data: dict[str, Any]) -> dict[str, Any]:
        return {k: self._serializer.serialize(v) for k, v in data.items()}

    def _scan_all(self, table_key: str, **kwargs) -> list[dict[str, Any]]:
        """Scan a DynamoDB table handling LastEvaluatedKey pagination."""
        table = self._table(table_key)
        items: list[dict[str, Any]] = []
        scan_kwargs = dict(kwargs)
        while True:
            resp = table.scan(**scan_kwargs)
            items.extend(from_dynamo(resp.get("Items", [])))
            last_key = resp.get("LastEvaluatedKey")
            if not last_key:
                break
            scan_kwargs["ExclusiveStartKey"] = last_key
        return items

    def _query_all(self, table_key: str, **kwargs) -> list[dict[str, Any]]:
        """Query a DynamoDB table/GSI handling LastEvaluatedKey pagination."""
        table = self._table(table_key)
        items: list[dict[str, Any]] = []
        query_kwargs = dict(kwargs)
        while True:
            resp = table.query(**query_kwargs)
            items.extend(from_dynamo(resp.get("Items", [])))
            last_key = resp.get("LastEvaluatedKey")
            if not last_key:
                break
            query_kwargs["ExclusiveStartKey"] = last_key
        return items

    # ---- Table Initialization & Health ----

    def init_tables(self) -> list[str]:
        """Create required DynamoDB tables with GSIs, PAY_PER_REQUEST billing, and Project tag."""
        client = self._get_client()
        existing = set()
        paginator = client.get_paginator("list_tables")
        for page in paginator.paginate():
            existing.update(page.get("TableNames", []))

        tags = [{"Key": "Project", "Value": self.project_tag}]
        schemas = [
            {
                "TableName": self.table_names["users"],
                "KeySchema": [{"AttributeName": "email", "KeyType": "HASH"}],
                "AttributeDefinitions": [
                    {"AttributeName": "email", "AttributeType": "S"},
                    {"AttributeName": "role", "AttributeType": "S"},
                ],
                "GlobalSecondaryIndexes": [
                    {
                        "IndexName": "role-index",
                        "KeySchema": [{"AttributeName": "role", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                ],
                "BillingMode": "PAY_PER_REQUEST",
                "Tags": tags,
            },
            {
                "TableName": self.table_names["inventory"],
                "KeySchema": [{"AttributeName": "blood_group", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "blood_group", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST",
                "Tags": tags,
            },
            {
                "TableName": self.table_names["requests"],
                "KeySchema": [{"AttributeName": "request_id", "KeyType": "HASH"}],
                "AttributeDefinitions": [
                    {"AttributeName": "request_id", "AttributeType": "S"},
                    {"AttributeName": "requester_email", "AttributeType": "S"},
                    {"AttributeName": "status", "AttributeType": "S"},
                ],
                "GlobalSecondaryIndexes": [
                    {
                        "IndexName": "requester_email-index",
                        "KeySchema": [{"AttributeName": "requester_email", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"},
                    },
                    {
                        "IndexName": "status-index",
                        "KeySchema": [{"AttributeName": "status", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"},
                    },
                ],
                "BillingMode": "PAY_PER_REQUEST",
                "Tags": tags,
            },
            {
                "TableName": self.table_names["schedules"],
                "KeySchema": [{"AttributeName": "schedule_id", "KeyType": "HASH"}],
                "AttributeDefinitions": [
                    {"AttributeName": "schedule_id", "AttributeType": "S"},
                    {"AttributeName": "donor_email", "AttributeType": "S"},
                ],
                "GlobalSecondaryIndexes": [
                    {
                        "IndexName": "donor_email-index",
                        "KeySchema": [{"AttributeName": "donor_email", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"},
                    }
                ],
                "BillingMode": "PAY_PER_REQUEST",
                "Tags": tags,
            },
            {
                "TableName": self.table_names["notifications"],
                "KeySchema": [{"AttributeName": "notification_id", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "notification_id", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST",
                "Tags": tags,
            },
        ]

        created: list[str] = []
        for schema in schemas:
            tname = schema["TableName"]
            if tname not in existing:
                logger.info("Creating DynamoDB table %s in %s", tname, self.region)
                create_kwargs = dict(schema)
                if self.endpoint_url:
                    # DynamoDB Local may not support Tags on create_table in older versions
                    create_kwargs.pop("Tags", None)
                client.create_table(**create_kwargs)
                client.get_waiter("table_exists").wait(TableName=tname)
                created.append(tname)

        self.ensure_default_inventory()
        return created

    def ensure_default_inventory(self) -> None:
        """Create baseline blood group records if missing without overwriting existing counts."""
        now = utc_now_iso()
        table = self._table("inventory")
        for bg in BLOOD_GROUPS:
            try:
                table.put_item(
                    Item={
                        "blood_group": bg,
                        "units": 0,
                        "min_threshold": DEFAULT_THRESHOLDS.get(bg, 8),
                        "center_name": DONATION_CENTERS[0],
                        "updated_at": now,
                        "updated_by": "system-init",
                    },
                    ConditionExpression="attribute_not_exists(blood_group)",
                )
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise

    def health_check(self) -> dict[str, Any]:
        """Verify DynamoDB connectivity without leaking sensitive credentials or ARNs."""
        try:
            resp = self._get_client().describe_table(TableName=self.table_names["inventory"])
            table_status = resp.get("Table", {}).get("TableStatus", "UNKNOWN")
            return {
                "status": "ok" if table_status == "ACTIVE" else "degraded",
                "database": "dynamodb",
                "region": self.region,
                "inventory_table_status": table_status,
                "sns_configured": bool(self.sns_topic_arn),
            }
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("Health check failed against DynamoDB: %s", type(exc).__name__)
            return {
                "status": "degraded",
                "database": "dynamodb",
                "region": self.region,
                "error": "DynamoDB table unreachable or IAM permissions/tables not initialized.",
            }

    # ---- Users ----

    def get_user(self, email: str) -> dict[str, Any] | None:
        norm = email.strip().lower()
        if not norm:
            return None
        try:
            resp = self._table("users").get_item(Key={"email": norm})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB get_user failed: %s", exc)
            raise StorageError("Unable to reach DynamoDB user store.") from exc

    def create_user(self, user: dict[str, Any]) -> bool:
        doc = dict(user)
        doc["email"] = doc["email"].strip().lower()
        try:
            self._table("users").put_item(
                Item=doc,
                ConditionExpression="attribute_not_exists(email)",
            )
            return True
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False
            logger.error("DynamoDB create_user failed: %s", exc)
            raise StorageError("Unable to create user record in DynamoDB.") from exc
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB create_user connection error: %s", exc)
            raise StorageError("AWS credentials or DynamoDB connection unavailable.") from exc

    def update_user_profile(self, email: str, updates: dict[str, Any]) -> None:
        norm = email.strip().lower()
        expr_parts = []
        attr_names = {}
        attr_values = {}
        for idx, (k, v) in enumerate(updates.items()):
            nk = f"#k{idx}"
            vk = f":v{idx}"
            expr_parts.append(f"{nk} = {vk}")
            attr_names[nk] = k
            attr_values[vk] = v
        try:
            self._table("users").update_item(
                Key={"email": norm},
                UpdateExpression="SET " + ", ".join(expr_parts),
                ConditionExpression="attribute_exists(email)",
                ExpressionAttributeNames=attr_names,
                ExpressionAttributeValues=attr_values,
            )
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB update_user_profile failed: %s", exc)
            raise StorageError("Unable to update user profile.") from exc

    def list_users(self, role: str | None = None) -> list[dict[str, Any]]:
        try:
            if role:
                users = self._query_all(
                    "users",
                    IndexName="role-index",
                    KeyConditionExpression=Key("role").eq(role),
                )
            else:
                users = self._scan_all("users")
            users.sort(key=lambda u: u.get("created_at", ""), reverse=True)
            return users
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB list_users failed: %s", exc)
            raise StorageError("Unable to load users from DynamoDB.") from exc

    # ---- Inventory ----

    def list_inventory(self) -> list[dict[str, Any]]:
        try:
            items = self._scan_all("inventory")
            order = {bg: idx for idx, bg in enumerate(BLOOD_GROUPS)}
            items.sort(key=lambda x: order.get(x.get("blood_group", ""), 99))
            return items
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB list_inventory failed: %s", exc)
            raise StorageError("Unable to load blood bank inventory from DynamoDB.") from exc

    def get_inventory_item(self, blood_group: str) -> dict[str, Any] | None:
        try:
            resp = self._table("inventory").get_item(Key={"blood_group": blood_group})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB get_inventory_item failed: %s", exc)
            raise StorageError("Unable to read blood group inventory.") from exc

    def set_inventory(
        self,
        blood_group: str,
        units: int,
        min_threshold: int,
        center_name: str,
        updated_by: str,
    ) -> None:
        try:
            self._table("inventory").put_item(
                Item={
                    "blood_group": blood_group,
                    "units": units,
                    "min_threshold": min_threshold,
                    "center_name": center_name,
                    "updated_at": utc_now_iso(),
                    "updated_by": updated_by,
                }
            )
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB set_inventory failed: %s", exc)
            raise StorageError("Unable to save inventory record.") from exc

    def adjust_inventory_units(
        self,
        blood_group: str,
        delta: int,
        updated_by: str,
        center_name: str | None = None,
        min_threshold: int | None = None,
    ) -> tuple[bool, str]:
        """Conditionally increment or decrement blood stock units."""
        ts = utc_now_iso()
        try:
            if delta < 0:
                required = abs(delta)
                expr = "SET units = units - :req, updated_at = :ts, updated_by = :by"
                vals: dict[str, Any] = {":req": required, ":ts": ts, ":by": updated_by}
                if center_name:
                    expr += ", center_name = :cn"
                    vals[":cn"] = center_name
                if min_threshold is not None:
                    expr += ", min_threshold = :mt"
                    vals[":mt"] = min_threshold
                self._table("inventory").update_item(
                    Key={"blood_group": blood_group},
                    UpdateExpression=expr,
                    ConditionExpression="attribute_exists(blood_group) AND units >= :req",
                    ExpressionAttributeValues=vals,
                )
                return True, f"Deducted {required} unit(s) of {blood_group}."

            expr = "SET units = if_not_exists(units, :zero) + :delta, updated_at = :ts, updated_by = :by"
            vals = {":zero": 0, ":delta": delta, ":ts": ts, ":by": updated_by}
            if center_name:
                expr += ", center_name = :cn"
                vals[":cn"] = center_name
            if min_threshold is not None:
                expr += ", min_threshold = :mt"
                vals[":mt"] = min_threshold
            self._table("inventory").update_item(
                Key={"blood_group": blood_group},
                UpdateExpression=expr,
                ExpressionAttributeValues=vals,
            )
            return True, f"Added {delta} unit(s) of {blood_group}."
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                current = self.get_inventory_item(blood_group)
                avail = current.get("units", 0) if current else 0
                return False, f"Insufficient {blood_group} stock ({avail} units available)."
            logger.error("DynamoDB adjust_inventory_units failed: %s", exc)
            raise StorageError("Unable to update blood bank inventory.") from exc
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB adjust_inventory_units connection error: %s", exc)
            raise StorageError("Unable to reach DynamoDB inventory store.") from exc

    # ---- Blood Requests ----

    def create_request(self, req_doc: dict[str, Any]) -> None:
        try:
            self._table("requests").put_item(
                Item=req_doc,
                ConditionExpression="attribute_not_exists(request_id)",
            )
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB create_request failed: %s", exc)
            raise StorageError("Unable to submit blood request to DynamoDB.") from exc

    def get_request(self, request_id: str) -> dict[str, Any] | None:
        try:
            resp = self._table("requests").get_item(Key={"request_id": request_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB get_request failed: %s", exc)
            raise StorageError("Unable to retrieve blood request.") from exc

    def list_requests(self, requester_email: str | None = None) -> list[dict[str, Any]]:
        try:
            if requester_email:
                items = self._query_all(
                    "requests",
                    IndexName="requester_email-index",
                    KeyConditionExpression=Key("requester_email").eq(requester_email),
                )
            else:
                items = self._scan_all("requests")
            urgency_rank = {"emergency": 0, "urgent": 1, "normal": 2}
            items.sort(
                key=lambda x: (
                    0 if x.get("status") in {"pending", "approved"} else 1,
                    urgency_rank.get(x.get("urgency", "normal"), 3),
                    x.get("created_at", ""),
                )
            )
            return items
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB list_requests failed: %s", exc)
            raise StorageError("Unable to list blood requests from DynamoDB.") from exc

    def update_request_status(
        self,
        request_id: str,
        new_status: str,
        allowed_from: list[str],
        admin_notes: str = "",
    ) -> tuple[bool, str]:
        ts = utc_now_iso()
        in_placeholders = {f":s{i}": st for i, st in enumerate(allowed_from)}
        expr_vals = {":st": new_status, ":an": admin_notes, ":ts": ts, **in_placeholders}
        cond = "#st IN (" + ", ".join(in_placeholders.keys()) + ")"
        try:
            self._table("requests").update_item(
                Key={"request_id": request_id},
                UpdateExpression="SET #st = :st, admin_notes = :an, updated_at = :ts",
                ConditionExpression=cond,
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues=expr_vals,
            )
            return True, f"Request {request_id} updated to {new_status}."
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False, f"Request {request_id} cannot transition to {new_status} from its current state."
            logger.error("DynamoDB update_request_status failed: %s", exc)
            raise StorageError("Unable to update request status.") from exc
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB update_request_status error: %s", exc)
            raise StorageError("Unable to reach DynamoDB.") from exc

    def fulfill_request_transaction(
        self, request_id: str, blood_group: str, units_needed: int, admin_email: str, admin_notes: str
    ) -> tuple[bool, str]:
        """Atomically deduct inventory and mark a blood request fulfilled using TransactWriteItems."""
        ts = utc_now_iso()
        note = admin_notes or f"Dispatched {units_needed} unit(s) of {blood_group}."
        try:
            self._get_client().transact_write_items(
                TransactItems=[
                    {
                        "Update": {
                            "TableName": self.table_names["inventory"],
                            "Key": self._serialize_item({"blood_group": blood_group}),
                            "UpdateExpression": "SET units = units - :req, updated_at = :ts, updated_by = :by",
                            "ConditionExpression": "attribute_exists(blood_group) AND units >= :req",
                            "ExpressionAttributeValues": self._serialize_item(
                                {":req": units_needed, ":ts": ts, ":by": admin_email}
                            ),
                        }
                    },
                    {
                        "Update": {
                            "TableName": self.table_names["requests"],
                            "Key": self._serialize_item({"request_id": request_id}),
                            "UpdateExpression": "SET #st = :fulfilled, admin_notes = :an, updated_at = :ts",
                            "ConditionExpression": "#st IN (:pending, :approved)",
                            "ExpressionAttributeNames": {"#st": "status"},
                            "ExpressionAttributeValues": self._serialize_item(
                                {
                                    ":fulfilled": "fulfilled",
                                    ":pending": "pending",
                                    ":approved": "approved",
                                    ":an": note,
                                    ":ts": ts,
                                }
                            ),
                        }
                    },
                ]
            )
            return True, f"Request {request_id} fulfilled and {units_needed} unit(s) of {blood_group} deducted."
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "TransactionCanceledException":
                reasons = exc.response.get("CancellationReasons", [])
                if len(reasons) > 0 and reasons[0].get("Code") == "ConditionalCheckFailed":
                    current = self.get_inventory_item(blood_group)
                    avail = current.get("units", 0) if current else 0
                    return False, f"Insufficient {blood_group} inventory ({avail} unit(s) available, {units_needed} needed)."
                return False, f"Request {request_id} is no longer pending or approved."
            logger.error("DynamoDB fulfill_request_transaction failed: %s", exc)
            raise StorageError("Atomic fulfillment transaction failed in DynamoDB.") from exc
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB transaction connection error: %s", exc)
            raise StorageError("Unable to reach DynamoDB for fulfillment transaction.") from exc

    # ---- Donor Schedules ----

    def create_schedule(self, sched_doc: dict[str, Any]) -> None:
        try:
            self._table("schedules").put_item(
                Item=sched_doc,
                ConditionExpression="attribute_not_exists(schedule_id)",
            )
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB create_schedule failed: %s", exc)
            raise StorageError("Unable to schedule donor appointment.") from exc

    def get_schedule(self, schedule_id: str) -> dict[str, Any] | None:
        try:
            resp = self._table("schedules").get_item(Key={"schedule_id": schedule_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB get_schedule failed: %s", exc)
            raise StorageError("Unable to read appointment.") from exc

    def list_schedules(self, donor_email: str | None = None) -> list[dict[str, Any]]:
        try:
            if donor_email:
                items = self._query_all(
                    "schedules",
                    IndexName="donor_email-index",
                    KeyConditionExpression=Key("donor_email").eq(donor_email),
                )
            else:
                items = self._scan_all("schedules")
            items.sort(key=lambda x: x.get("scheduled_date", ""), reverse=True)
            return items
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB list_schedules failed: %s", exc)
            raise StorageError("Unable to list donor appointments.") from exc

    def cancel_schedule(self, schedule_id: str) -> tuple[bool, str]:
        ts = utc_now_iso()
        try:
            self._table("schedules").update_item(
                Key={"schedule_id": schedule_id},
                UpdateExpression="SET #st = :cancelled, updated_at = :ts",
                ConditionExpression="#st = :scheduled",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={":cancelled": "cancelled", ":scheduled": "scheduled", ":ts": ts},
            )
            return True, f"Appointment {schedule_id} cancelled."
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False, "Only scheduled appointments can be cancelled."
            logger.error("DynamoDB cancel_schedule failed: %s", exc)
            raise StorageError("Unable to cancel appointment.") from exc
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB cancel_schedule error: %s", exc)
            raise StorageError("Unable to reach DynamoDB.") from exc

    def complete_schedule_transaction(
        self, sched: dict[str, Any], units_collected: int, admin_email: str
    ) -> tuple[bool, str]:
        """Atomically complete a donation appointment, credit inventory, and update donor last_donation."""
        ts = utc_now_iso()
        bg = sched["blood_group"]
        sched_id = sched["schedule_id"]
        donation_date = sched.get("scheduled_date") or ts[:10]
        try:
            self._get_client().transact_write_items(
                TransactItems=[
                    {
                        "Update": {
                            "TableName": self.table_names["schedules"],
                            "Key": self._serialize_item({"schedule_id": sched_id}),
                            "UpdateExpression": "SET #st = :completed, units_collected = :uc, updated_at = :ts",
                            "ConditionExpression": "#st = :scheduled",
                            "ExpressionAttributeNames": {"#st": "status"},
                            "ExpressionAttributeValues": self._serialize_item(
                                {
                                    ":completed": "completed",
                                    ":scheduled": "scheduled",
                                    ":uc": units_collected,
                                    ":ts": ts,
                                }
                            ),
                        }
                    },
                    {
                        "Update": {
                            "TableName": self.table_names["inventory"],
                            "Key": self._serialize_item({"blood_group": bg}),
                            "UpdateExpression": (
                                "SET units = if_not_exists(units, :zero) + :uc, "
                                "center_name = :cn, updated_at = :ts, updated_by = :by"
                            ),
                            "ExpressionAttributeValues": self._serialize_item(
                                {
                                    ":zero": 0,
                                    ":uc": units_collected,
                                    ":cn": sched.get("donation_center", DONATION_CENTERS[0]),
                                    ":ts": ts,
                                    ":by": admin_email,
                                }
                            ),
                        }
                    },
                    {
                        "Update": {
                            "TableName": self.table_names["users"],
                            "Key": self._serialize_item({"email": sched["donor_email"]}),
                            "UpdateExpression": "SET last_donation = :ld",
                            "ExpressionAttributeValues": self._serialize_item({":ld": donation_date}),
                        }
                    },
                ]
            )
            return True, f"Donation {sched_id} completed and +{units_collected} unit(s) of {bg} added to stock."
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "TransactionCanceledException":
                return False, f"Appointment {sched_id} is no longer in scheduled state."
            logger.error("DynamoDB complete_schedule_transaction failed: %s", exc)
            raise StorageError("Unable to complete donation transaction.") from exc
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB complete_schedule_transaction error: %s", exc)
            raise StorageError("Unable to reach DynamoDB.") from exc

    # ---- Emergency Notifications & Donor Pledges ----

    def create_notification(self, notif_doc: dict[str, Any]) -> str:
        """Persist notification in DynamoDB and optionally publish non-PII alert to Amazon SNS."""
        sns_status = "not_configured"
        doc = dict(notif_doc)
        try:
            self._table("notifications").put_item(
                Item=doc,
                ConditionExpression="attribute_not_exists(notification_id)",
            )
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB create_notification failed: %s", exc)
            raise StorageError("Unable to record emergency notification.") from exc

        sns = self._get_sns()
        if sns and self.sns_topic_arn and doc.get("severity") in {"emergency", "urgent"}:
            try:
                # Publish only non-PII operational data; never broadcast patient/donor personal data.
                sns.publish(
                    TopicArn=self.sns_topic_arn,
                    Subject=f"[BloodBridge {doc.get('severity', '').upper()}] {doc.get('blood_group')} Needed",
                    Message=(
                        f"{doc.get('title')}\n"
                        f"Blood Group Needed: {doc.get('blood_group')}\n"
                        f"Compatible Donor Groups: {', '.join(doc.get('compatible_groups', []))}\n"
                        f"Facility: {doc.get('hospital_name', 'BloodBridge Hub')}\n"
                        f"Reference ID: {doc.get('notification_id')}\n"
                        "Please sign in to BloodBridge to pledge or schedule a donation."
                    ),
                )
                sns_status = "published_to_topic"
            except (ClientError, BotoCoreError, NoCredentialsError) as exc:
                logger.warning("Optional SNS publish failed (notification saved in DynamoDB): %s", type(exc).__name__)
                sns_status = "failed"
        return sns_status

    def list_notifications(self, active_only: bool = False) -> list[dict[str, Any]]:
        try:
            items = self._scan_all("notifications")
            if active_only:
                items = [n for n in items if n.get("active", True)]
            items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
            return items
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB list_notifications failed: %s", exc)
            raise StorageError("Unable to load notifications from DynamoDB.") from exc

    def get_notification(self, notification_id: str) -> dict[str, Any] | None:
        try:
            resp = self._table("notifications").get_item(Key={"notification_id": notification_id})
            item = resp.get("Item")
            return from_dynamo(item) if item else None
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB get_notification failed: %s", exc)
            raise StorageError("Unable to read notification.") from exc

    def add_notification_pledge(self, notification_id: str, pledge: dict[str, Any]) -> tuple[bool, str]:
        notif = self.get_notification(notification_id)
        if not notif or not notif.get("active", True):
            return False, "This alert is no longer active."

        pledges = list(notif.get("pledges", []))
        if any(p.get("donor_email") == pledge.get("donor_email") for p in pledges):
            return False, "You have already pledged for this alert."

        updated_pledges = pledges + [pledge]
        try:
            # Conditional check on current pledge count prevents lost concurrent pledges.
            self._table("notifications").update_item(
                Key={"notification_id": notification_id},
                UpdateExpression="SET pledges = :new_p",
                ConditionExpression="active = :act AND size(pledges) = :expected_len",
                ExpressionAttributeValues={
                    ":new_p": updated_pledges,
                    ":act": True,
                    ":expected_len": len(pledges),
                },
            )
            return True, "Thank you! Your donor pledge has been recorded."
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False, "Alert state changed concurrently; please refresh and retry."
            logger.error("DynamoDB add_notification_pledge failed: %s", exc)
            raise StorageError("Unable to record donor pledge.") from exc
        except (BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB add_notification_pledge error: %s", exc)
            raise StorageError("Unable to reach DynamoDB.") from exc

    def resolve_notification(self, notification_id: str) -> None:
        try:
            self._table("notifications").update_item(
                Key={"notification_id": notification_id},
                UpdateExpression="SET active = :act",
                ConditionExpression="attribute_exists(notification_id)",
                ExpressionAttributeValues={":act": False},
            )
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("DynamoDB resolve_notification failed: %s", exc)
            raise StorageError("Unable to resolve alert.") from exc


# ---------------------------------------------------------------------------
# Flask Application Setup & Security Middleware
# ---------------------------------------------------------------------------

app = Flask(__name__)

# Trust X-Forwarded-* headers only when behind Nginx in cloud/proxy deployments.
if os.environ.get("USE_PROXY_FIX", "true").lower() == "true":
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)

app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = os.environ.get("SESSION_COOKIE_SECURE", "false").lower() == "true"

store = BloodBridgeAWSStore()


def get_csrf_token() -> str:
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


def verify_csrf() -> None:
    expected = session.get("_csrf_token")
    submitted = request.form.get("csrf_token") or request.headers.get("X-CSRF-Token")
    if not expected or not submitted or not secrets.compare_digest(expected, submitted):
        abort(400, description="Invalid or missing CSRF token.")


def current_user() -> dict[str, Any] | None:
    email = session.get("user_email")
    if not email:
        return None
    try:
        return store.get_user(email)
    except StorageError:
        return None


def login_required(view: Callable) -> Callable:
    @wraps(view)
    def wrapped(*args, **kwargs):
        user = current_user()
        if not user:
            session.clear()
            flash("Please sign in to continue.", "warning")
            return redirect(url_for("login", next=request.path))
        return view(*args, **kwargs)

    return wrapped


def role_required(*roles: str) -> Callable:
    def decorator(view: Callable) -> Callable:
        @wraps(view)
        @login_required
        def wrapped(*args, **kwargs):
            user = current_user()
            if not user or user.get("role") not in roles:
                flash("Access denied: your account role does not permit this action.", "danger")
                return redirect(url_for("dashboard"))
            return view(*args, **kwargs)

        return wrapped

    return decorator


@app.context_processor
def inject_template_globals() -> dict[str, Any]:
    user = current_user()
    active_emergencies: list[dict[str, Any]] = []
    try:
        notifs = store.list_notifications(active_only=True)
        active_emergencies = [n for n in notifs if n.get("severity") == "emergency"]
    except StorageError:
        active_emergencies = []

    return {
        "current_user": user,
        "csrf_token": get_csrf_token,
        "blood_groups": BLOOD_GROUPS,
        "compatible_donors": COMPATIBLE_DONORS,
        "donation_centers": DONATION_CENTERS,
        "time_slots": TIME_SLOTS,
        "active_emergencies": active_emergencies,
        "aws_region": store.region,
    }


@app.errorhandler(StorageError)
def handle_storage_error(err: StorageError):
    flash(f"Cloud storage notice: {err}", "danger")
    return render_template("index.html", inventory=[], summary={"total_units": 0, "low_stock": [], "low_stock_count": 0}), 503


def summarize_inventory(inventory: list[dict[str, Any]]) -> dict[str, Any]:
    total_units = sum(int(item.get("units", 0)) for item in inventory)
    low_stock = [item for item in inventory if int(item.get("units", 0)) < int(item.get("min_threshold", 8))]
    return {
        "total_units": total_units,
        "low_stock": low_stock,
        "low_stock_count": len(low_stock),
    }


# ---------------------------------------------------------------------------
# Public & Authentication Routes
# ---------------------------------------------------------------------------


@app.route("/")
def index():
    aws_error = None
    try:
        inventory = store.list_inventory()
    except StorageError as exc:
        inventory = []
        aws_error = str(exc)
    summary = summarize_inventory(inventory)
    return render_template("index.html", inventory=inventory, summary=summary, aws_error=aws_error)


@app.route("/register", methods=["GET", "POST"])
def register():
    if current_user():
        return redirect(url_for("dashboard"))

    admin_invite_configured = bool(os.environ.get("ADMIN_INVITE_CODE", "").strip())

    if request.method == "POST":
        verify_csrf()
        full_name = clean_str(request.form.get("full_name"), 120)
        email = clean_str(request.form.get("email"), 150).lower()
        password = request.form.get("password") or ""
        role = clean_str(request.form.get("role"), 20).lower()
        blood_group = clean_str(request.form.get("blood_group"), 5)
        phone = clean_str(request.form.get("phone"), 30)
        city = clean_str(request.form.get("city"), 100)
        last_donation = clean_str(request.form.get("last_donation"), 20)
        admin_code = clean_str(request.form.get("admin_code"), 64)

        if not full_name or not EMAIL_RE.match(email) or len(password) < 8:
            flash("Enter a valid full name, email address, and password (at least 8 characters).", "danger")
            return render_template("register.html", admin_invite_configured=admin_invite_configured)

        if role not in {"donor", "recipient", "admin"}:
            flash("Select a valid account role.", "danger")
            return render_template("register.html", admin_invite_configured=admin_invite_configured)

        if role == "admin":
            expected_code = os.environ.get("ADMIN_INVITE_CODE", "").strip()
            if not expected_code or not secrets.compare_digest(admin_code, expected_code):
                flash("Invalid or disabled Admin Invite Code.", "danger")
                return render_template("register.html", admin_invite_configured=admin_invite_configured)

        if blood_group not in BLOOD_GROUPS:
            flash("Select a valid blood group.", "danger")
            return render_template("register.html", admin_invite_configured=admin_invite_configured)

        if last_donation and not DATE_RE.match(last_donation):
            flash("Last donation date must be in YYYY-MM-DD format.", "danger")
            return render_template("register.html", admin_invite_configured=admin_invite_configured)

        user_doc = {
            "email": email,
            "full_name": full_name,
            "role": role,
            "blood_group": blood_group,
            "phone": phone,
            "city": city,
            "available": role == "donor",
            "last_donation": last_donation if role == "donor" else "",
            "password_hash": generate_password_hash(password),
            "created_at": utc_now_iso(),
        }

        if not store.create_user(user_doc):
            flash("An account with this email already exists.", "warning")
            return render_template("register.html", admin_invite_configured=admin_invite_configured)

        session["user_email"] = email
        flash(f"Account created. Welcome to BloodBridge, {full_name}!", "success")
        return redirect(url_for("dashboard"))

    return render_template("register.html", admin_invite_configured=admin_invite_configured)


@app.route("/login", methods=["GET", "POST"])
def login():
    if current_user():
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        verify_csrf()
        email = clean_str(request.form.get("email"), 150).lower()
        password = request.form.get("password") or ""

        user = store.get_user(email)
        if not user or not check_password_hash(user.get("password_hash", ""), password):
            flash("Invalid email or password.", "danger")
            return render_template("login.html")

        session["user_email"] = user["email"]
        flash(f"Signed in as {user['full_name']} ({user['role'].title()}).", "success")
        next_url = request.args.get("next", "")
        if next_url.startswith("/") and not next_url.startswith("//"):
            return redirect(next_url)
        return redirect(url_for("dashboard"))

    return render_template("login.html")


@app.route("/logout", methods=["POST"])
def logout():
    verify_csrf()
    session.clear()
    flash("Signed out successfully.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Role Dashboards & Donor Profile
# ---------------------------------------------------------------------------


@app.route("/dashboard")
@login_required
def dashboard():
    user = current_user()
    inventory = store.list_inventory()
    summary = summarize_inventory(inventory)
    notifications = store.list_notifications(active_only=True)

    if user["role"] == "admin":
        all_requests = store.list_requests()
        all_schedules = store.list_schedules()
        donors = store.list_users("donor")
        pending = [r for r in all_requests if r.get("status") in {"pending", "approved"}]
        emergencies = [r for r in pending if r.get("urgency") == "emergency"]
        return render_template(
            "dashboard.html",
            inventory=inventory,
            summary=summary,
            requests_list=all_requests[:8],
            schedules_list=all_schedules[:8],
            donors_list=donors[:10],
            notifications=notifications[:6],
            stats={
                "total_units": summary["total_units"],
                "low_stock_count": summary["low_stock_count"],
                "pending_requests": len(pending),
                "emergency_requests": len(emergencies),
                "total_donors": len(donors),
                "scheduled_donations": len([s for s in all_schedules if s.get("status") == "scheduled"]),
            },
        )

    if user["role"] == "donor":
        my_schedules = store.list_schedules(donor_email=user["email"])
        matching_alerts = [
            n
            for n in notifications
            if user.get("blood_group") in n.get("compatible_groups", [n.get("blood_group")])
        ]
        return render_template(
            "dashboard.html",
            inventory=inventory,
            summary=summary,
            schedules_list=my_schedules,
            notifications=matching_alerts,
        )

    # Recipient dashboard
    my_requests = store.list_requests(requester_email=user["email"])
    return render_template(
        "dashboard.html",
        inventory=inventory,
        summary=summary,
        requests_list=my_requests,
        notifications=notifications[:5],
    )


@app.route("/donor/availability", methods=["POST"])
@role_required("donor")
def toggle_availability():
    verify_csrf()
    user = current_user()
    new_state = not bool(user.get("available", True))
    store.update_user_profile(user["email"], {"available": new_state})
    flash(
        "Your donor availability is now Active." if new_state else "Your donor availability is Paused.",
        "info",
    )
    return redirect(url_for("dashboard"))


# ---------------------------------------------------------------------------
# Blood Bank Inventory Management
# ---------------------------------------------------------------------------


@app.route("/inventory", methods=["GET", "POST"])
@login_required
def inventory_view():
    user = current_user()
    if request.method == "POST":
        verify_csrf()
        if user["role"] != "admin":
            flash("Only administrators can update blood bank inventory.", "danger")
            return redirect(url_for("inventory_view"))

        blood_group = clean_str(request.form.get("blood_group"), 5)
        action = clean_str(request.form.get("action"), 20).lower()
        units = parse_bounded_int(request.form.get("units"), default=0, minimum=0, maximum=1000)
        min_threshold = parse_bounded_int(request.form.get("min_threshold"), default=8, minimum=1, maximum=200)
        center_name = clean_str(request.form.get("center_name"), 120) or DONATION_CENTERS[0]

        if blood_group not in BLOOD_GROUPS:
            flash("Invalid blood group selected.", "danger")
            return redirect(url_for("inventory_view"))

        if action == "add":
            if units <= 0:
                flash("Enter at least 1 unit to add.", "warning")
            else:
                ok, msg = store.adjust_inventory_units(
                    blood_group, delta=units, updated_by=user["email"], center_name=center_name, min_threshold=min_threshold
                )
                flash(msg, "success" if ok else "danger")
        elif action == "deduct":
            if units <= 0:
                flash("Enter at least 1 unit to deduct.", "warning")
            else:
                ok, msg = store.adjust_inventory_units(
                    blood_group, delta=-units, updated_by=user["email"], center_name=center_name, min_threshold=min_threshold
                )
                flash(msg, "success" if ok else "danger")
        elif action == "set":
            store.set_inventory(blood_group, units, min_threshold, center_name, user["email"])
            flash(f"Set {blood_group} inventory to {units} unit(s) (safe min {min_threshold}).", "success")
        else:
            flash("Invalid inventory operation.", "danger")

        return redirect(url_for("inventory_view"))

    inventory = store.list_inventory()
    summary = summarize_inventory(inventory)
    return render_template("inventory.html", inventory=inventory, summary=summary)


# ---------------------------------------------------------------------------
# Blood Requests & Transactional Fulfillment
# ---------------------------------------------------------------------------


@app.route("/requests", methods=["GET", "POST"])
@login_required
def requests_view():
    user = current_user()

    if request.method == "POST":
        verify_csrf()
        if user["role"] not in {"recipient", "admin"}:
            flash("Only recipients or administrators can submit blood requests.", "danger")
            return redirect(url_for("requests_view"))

        blood_group = clean_str(request.form.get("blood_group"), 5)
        units_requested = parse_bounded_int(request.form.get("units_requested"), default=1, minimum=1, maximum=100)
        urgency = clean_str(request.form.get("urgency"), 20).lower()
        hospital_name = clean_str(request.form.get("hospital_name"), 140)
        patient_ref = clean_str(request.form.get("patient_ref"), 60)
        required_date = clean_str(request.form.get("required_date"), 20)
        contact_phone = clean_str(request.form.get("contact_phone"), 30) or user.get("phone", "")
        notes = clean_str(request.form.get("notes"), 400)

        if blood_group not in BLOOD_GROUPS or urgency not in {"normal", "urgent", "emergency"} or not hospital_name:
            flash("Provide a valid blood group, urgency level, and hospital name.", "danger")
            return redirect(url_for("requests_view"))

        if required_date and not DATE_RE.match(required_date):
            flash("Required date must be in YYYY-MM-DD format.", "danger")
            return redirect(url_for("requests_view"))

        now = utc_now_iso()
        req_id = f"REQ-{uuid.uuid4().hex[:8].upper()}"
        req_doc = {
            "request_id": req_id,
            "requester_email": user["email"],
            "requester_name": user["full_name"],
            "hospital_name": hospital_name,
            "patient_ref": patient_ref or "N/A",
            "blood_group": blood_group,
            "units_requested": units_requested,
            "urgency": urgency,
            "required_date": required_date or now[:10],
            "contact_phone": contact_phone,
            "notes": notes,
            "status": "pending",
            "admin_notes": "",
            "created_at": now,
            "updated_at": now,
        }
        store.create_request(req_doc)

        if urgency == "emergency":
            notif_id = f"ALRT-{uuid.uuid4().hex[:8].upper()}"
            sns_status = store.create_notification(
                {
                    "notification_id": notif_id,
                    "title": f"EMERGENCY {blood_group} Needed ({units_requested} units) — {hospital_name}",
                    "message": (
                        f"Emergency request {req_id} from {hospital_name}. "
                        f"{notes or 'Immediate compatible donor response requested.'}"
                    ),
                    "blood_group": blood_group,
                    "compatible_groups": COMPATIBLE_DONORS.get(blood_group, [blood_group]),
                    "severity": "emergency",
                    "request_id": req_id,
                    "hospital_name": hospital_name,
                    "created_by": user["email"],
                    "created_at": now,
                    "active": True,
                    "pledges": [],
                }
            )
            extra = " Optional SNS topic notified." if sns_status == "published_to_topic" else ""
            flash(f"Emergency request {req_id} created and alert {notif_id} posted.{extra}", "warning")
        else:
            flash(f"Blood request {req_id} submitted.", "success")

        return redirect(url_for("requests_view"))

    requests_list = (
        store.list_requests()
        if user["role"] == "admin"
        else store.list_requests(requester_email=user["email"])
    )
    inventory_map = {item["blood_group"]: item for item in store.list_inventory()}
    return render_template("requests.html", requests_list=requests_list, inventory_map=inventory_map)


@app.route("/requests/<request_id>/action", methods=["POST"])
@login_required
def request_action(request_id: str):
    verify_csrf()
    user = current_user()
    req_doc = store.get_request(request_id)
    if not req_doc:
        flash("Blood request not found.", "danger")
        return redirect(url_for("requests_view"))

    action = clean_str(request.form.get("action"), 20).lower()
    admin_notes = clean_str(request.form.get("admin_notes"), 300)

    if action == "cancel":
        if user["role"] != "admin" and req_doc.get("requester_email") != user["email"]:
            flash("Unauthorized: you can only cancel your own blood requests.", "danger")
            return redirect(url_for("requests_view"))
        ok, msg = store.update_request_status(
            request_id, "cancelled", ["pending", "approved"], admin_notes or "Cancelled by requester."
        )
        flash(msg, "info" if ok else "warning")
        return redirect(url_for("requests_view"))

    if user["role"] != "admin":
        flash("Only administrators can approve, fulfill, or reject requests.", "danger")
        return redirect(url_for("requests_view"))

    if action == "approve":
        ok, msg = store.update_request_status(
            request_id, "approved", ["pending"], admin_notes or "Approved for cross-match and dispatch."
        )
        flash(msg, "success" if ok else "warning")
    elif action == "reject":
        ok, msg = store.update_request_status(
            request_id, "rejected", ["pending", "approved"], admin_notes or "Unable to fulfill."
        )
        flash(msg, "info" if ok else "warning")
    elif action == "fulfill":
        ok, msg = store.fulfill_request_transaction(
            request_id=request_id,
            blood_group=req_doc["blood_group"],
            units_needed=int(req_doc["units_requested"]),
            admin_email=user["email"],
            admin_notes=admin_notes,
        )
        flash(msg, "success" if ok else "danger")
    else:
        flash("Unsupported request action.", "danger")

    return redirect(url_for("requests_view"))


# ---------------------------------------------------------------------------
# Donor Scheduling
# ---------------------------------------------------------------------------


@app.route("/schedules", methods=["GET", "POST"])
@login_required
def schedules_view():
    user = current_user()

    if request.method == "POST":
        verify_csrf()
        if user["role"] != "donor":
            flash("Only donors can book donation appointments.", "danger")
            return redirect(url_for("schedules_view"))

        donation_center = clean_str(request.form.get("donation_center"), 140)
        scheduled_date = clean_str(request.form.get("scheduled_date"), 20)
        time_slot = clean_str(request.form.get("time_slot"), 40)
        health_notes = clean_str(request.form.get("health_notes"), 350)
        eligible = request.form.get("eligibility_confirm") == "yes"

        if not eligible:
            flash("Confirm the health eligibility checklist before scheduling.", "warning")
            return redirect(url_for("schedules_view"))

        if donation_center not in DONATION_CENTERS or not DATE_RE.match(scheduled_date) or time_slot not in TIME_SLOTS:
            flash("Select a valid donation center, date (YYYY-MM-DD), and time slot.", "danger")
            return redirect(url_for("schedules_view"))

        now = utc_now_iso()
        sched_id = f"SCH-{uuid.uuid4().hex[:8].upper()}"
        store.create_schedule(
            {
                "schedule_id": sched_id,
                "donor_email": user["email"],
                "donor_name": user["full_name"],
                "blood_group": user["blood_group"],
                "donation_center": donation_center,
                "scheduled_date": scheduled_date,
                "time_slot": time_slot,
                "health_notes": health_notes or "Pre-screening confirmed.",
                "status": "scheduled",
                "units_collected": 0,
                "created_at": now,
                "updated_at": now,
            }
        )
        flash(f"Donation appointment {sched_id} confirmed for {scheduled_date} ({time_slot}).", "success")
        return redirect(url_for("schedules_view"))

    schedules_list = (
        store.list_schedules()
        if user["role"] == "admin"
        else store.list_schedules(donor_email=user["email"])
    )
    return render_template("schedules.html", schedules_list=schedules_list)


@app.route("/schedules/<schedule_id>/action", methods=["POST"])
@login_required
def schedule_action(schedule_id: str):
    verify_csrf()
    user = current_user()
    sched = store.get_schedule(schedule_id)
    if not sched:
        flash("Appointment not found.", "danger")
        return redirect(url_for("schedules_view"))

    action = clean_str(request.form.get("action"), 20).lower()

    if action == "cancel":
        if user["role"] != "admin" and sched.get("donor_email") != user["email"]:
            flash("Unauthorized: you can only cancel your own appointments.", "danger")
            return redirect(url_for("schedules_view"))
        ok, msg = store.cancel_schedule(schedule_id)
        flash(msg, "info" if ok else "warning")
        return redirect(url_for("schedules_view"))

    if user["role"] != "admin":
        flash("Only administrators can mark donations completed.", "danger")
        return redirect(url_for("schedules_view"))

    if action == "complete":
        units = parse_bounded_int(request.form.get("units_collected"), default=1, minimum=1, maximum=3)
        ok, msg = store.complete_schedule_transaction(sched, units, user["email"])
        flash(msg, "success" if ok else "warning")
    else:
        flash("Unsupported schedule action.", "danger")

    return redirect(url_for("schedules_view"))


# ---------------------------------------------------------------------------
# Emergency Notifications & Donor Pledges
# ---------------------------------------------------------------------------


@app.route("/notifications", methods=["GET", "POST"])
@login_required
def notifications_view():
    user = current_user()

    if request.method == "POST":
        verify_csrf()
        if user["role"] != "admin":
            flash("Only administrators can broadcast system alerts.", "danger")
            return redirect(url_for("notifications_view"))

        title = clean_str(request.form.get("title"), 140)
        message = clean_str(request.form.get("message"), 400)
        blood_group = clean_str(request.form.get("blood_group"), 5)
        severity = clean_str(request.form.get("severity"), 20).lower()
        hospital_name = clean_str(request.form.get("hospital_name"), 140) or DONATION_CENTERS[0]

        if not title or not message or blood_group not in BLOOD_GROUPS or severity not in {"emergency", "urgent", "info"}:
            flash("Provide valid alert title, message, blood group, and severity.", "danger")
            return redirect(url_for("notifications_view"))

        notif_id = f"ALRT-{uuid.uuid4().hex[:8].upper()}"
        sns_status = store.create_notification(
            {
                "notification_id": notif_id,
                "title": title,
                "message": message,
                "blood_group": blood_group,
                "compatible_groups": COMPATIBLE_DONORS.get(blood_group, [blood_group]),
                "severity": severity,
                "request_id": "",
                "hospital_name": hospital_name,
                "created_by": user["email"],
                "created_at": utc_now_iso(),
                "active": True,
                "pledges": [],
            }
        )
        msg = f"Alert {notif_id} posted to BloodBridge."
        if sns_status == "published_to_topic":
            msg += " Published to configured SNS topic (delivery depends on confirmed subscribers)."
        elif sns_status == "failed":
            msg += " Warning: optional SNS publish failed; check EC2 IAM role SNS permissions."
        flash(msg, "success")
        return redirect(url_for("notifications_view"))

    notifications = store.list_notifications(active_only=False)
    return render_template(
        "notifications.html",
        notifications=notifications,
        sns_configured=bool(store.sns_topic_arn),
    )


@app.route("/notifications/<notification_id>/pledge", methods=["POST"])
@role_required("donor")
def pledge_notification(notification_id: str):
    verify_csrf()
    user = current_user()
    notif = store.get_notification(notification_id)
    if not notif or not notif.get("active", True):
        flash("This alert is no longer active.", "warning")
        return redirect(url_for("notifications_view"))

    compatible = notif.get("compatible_groups", [notif.get("blood_group")])
    if user.get("blood_group") not in compatible:
        flash(
            f"Your blood group ({user.get('blood_group')}) is not compatible for {notif.get('blood_group')} recipients.",
            "warning",
        )
        return redirect(url_for("notifications_view"))

    ok, msg = store.add_notification_pledge(
        notification_id,
        {
            "donor_email": user["email"],
            "donor_name": user["full_name"],
            "blood_group": user["blood_group"],
            "phone": user.get("phone", ""),
            "pledged_at": utc_now_iso(),
        },
    )
    flash(msg, "success" if ok else "info")
    return redirect(url_for("notifications_view"))


@app.route("/notifications/<notification_id>/resolve", methods=["POST"])
@role_required("admin")
def resolve_notification(notification_id: str):
    verify_csrf()
    store.resolve_notification(notification_id)
    flash(f"Alert {notification_id} marked resolved.", "info")
    return redirect(url_for("notifications_view"))


# ---------------------------------------------------------------------------
# Health & JSON Endpoints
# ---------------------------------------------------------------------------


@app.route("/health")
def health():
    result = store.health_check()
    return jsonify(result), (200 if result.get("status") == "ok" else 503)


@app.route("/api/inventory")
@login_required
def api_inventory():
    inventory = store.list_inventory()
    return jsonify({"inventory": inventory, "summary": summarize_inventory(inventory)})


# ---------------------------------------------------------------------------
# Flask CLI Administrative Commands
# ---------------------------------------------------------------------------


@app.cli.command("init-db")
def cli_init_db() -> None:
    """Create all five DynamoDB tables and initialize default blood-group inventory."""
    created = store.init_tables()
    if created:
        click.echo(f"Created DynamoDB tables in {store.region}: {', '.join(created)}")
    else:
        click.echo(f"All DynamoDB tables already exist in {store.region}; baseline inventory verified.")


@app.cli.command("create-admin")
@click.option("--email", prompt="Admin email", help="Administrator login email")
@click.option("--name", default="BloodBridge Administrator", prompt="Full name", help="Administrator name")
@click.option("--blood-group", default="O+", type=click.Choice(BLOOD_GROUPS), help="Blood group")
@click.option(
    "--password",
    prompt=True,
    hide_input=True,
    confirmation_prompt=True,
    help="Administrator password (min 8 chars)",
)
def cli_create_admin(email: str, name: str, blood_group: str, password: str) -> None:
    """Create an administrator account securely in DynamoDB."""
    norm_email = email.strip().lower()
    if not EMAIL_RE.match(norm_email) or len(password) < 8:
        raise click.ClickException("Provide a valid email and a password of at least 8 characters.")

    created = store.create_user(
        {
            "email": norm_email,
            "full_name": clean_str(name, 120),
            "role": "admin",
            "blood_group": blood_group,
            "phone": "+1-555-0100",
            "city": "Lab Region",
            "available": False,
            "last_donation": "",
            "password_hash": generate_password_hash(password),
            "created_at": utc_now_iso(),
        }
    )
    if not created:
        raise click.ClickException(f"User {norm_email} already exists.")
    click.echo(f"Created admin account: {norm_email}")


@app.cli.command("seed-demo")
@click.option(
    "--demo-password",
    default=lambda: os.environ.get("DEMO_USER_PASSWORD", "BloodBridge#2026"),
    help="Synthetic demo password (override via --demo-password or DEMO_USER_PASSWORD)",
)
def cli_seed_demo(demo_password: str) -> None:
    """Seed synthetic sample inventory, donor/recipient accounts, and test workflows."""
    store.init_tables()
    now = utc_now_iso()

    sample_stock = {
        "A+": 22,
        "A-": 5,
        "B+": 16,
        "B-": 4,
        "AB+": 10,
        "AB-": 3,
        "O+": 28,
        "O-": 6,  # Deliberately below 12 threshold to demonstrate low-stock alerts
    }
    for bg, units in sample_stock.items():
        store.set_inventory(bg, units, DEFAULT_THRESHOLDS[bg], DONATION_CENTERS[0], "seed-demo")

    synthetic_users = [
        {
            "email": "donor.sample@example.org",
            "full_name": "Jordan Sample (Donor)",
            "role": "donor",
            "blood_group": "O-",
            "phone": "+1-555-0142",
            "city": "Sample City",
            "available": True,
            "last_donation": "2026-06-15",
            "password_hash": generate_password_hash(demo_password),
            "created_at": now,
        },
        {
            "email": "hospital.sample@example.org",
            "full_name": "Metro Trauma Coordinator",
            "role": "recipient",
            "blood_group": "A+",
            "phone": "+1-555-0199",
            "city": "Sample City",
            "available": False,
            "last_donation": "",
            "password_hash": generate_password_hash(demo_password),
            "created_at": now,
        },
    ]
    for u in synthetic_users:
        store.create_user(u)

    if not store.list_requests():
        req_id = f"REQ-{uuid.uuid4().hex[:8].upper()}"
        store.create_request(
            {
                "request_id": req_id,
                "requester_email": "hospital.sample@example.org",
                "requester_name": "Metro Trauma Coordinator",
                "hospital_name": "Metro General Hospital",
                "patient_ref": "CASE-ER-101",
                "blood_group": "O-",
                "units_requested": 4,
                "urgency": "emergency",
                "required_date": now[:10],
                "contact_phone": "+1-555-0199",
                "notes": "Synthetic sample emergency surgical request.",
                "status": "pending",
                "admin_notes": "",
                "created_at": now,
                "updated_at": now,
            }
        )
        store.create_notification(
            {
                "notification_id": f"ALRT-{uuid.uuid4().hex[:8].upper()}",
                "title": "CRITICAL O- Needed (4 units) — Metro General Hospital",
                "message": "Synthetic emergency alert for testing compatible donor pledges.",
                "blood_group": "O-",
                "compatible_groups": COMPATIBLE_DONORS["O-"],
                "severity": "emergency",
                "request_id": req_id,
                "hospital_name": "Metro General Hospital",
                "created_by": "hospital.sample@example.org",
                "created_at": now,
                "active": True,
                "pledges": [],
            }
        )

    if not store.list_schedules():
        store.create_schedule(
            {
                "schedule_id": f"SCH-{uuid.uuid4().hex[:8].upper()}",
                "donor_email": "donor.sample@example.org",
                "donor_name": "Jordan Sample (Donor)",
                "blood_group": "O-",
                "donation_center": DONATION_CENTERS[0],
                "scheduled_date": now[:10],
                "time_slot": TIME_SLOTS[1],
                "health_notes": "Synthetic sample appointment.",
                "status": "scheduled",
                "units_collected": 0,
                "created_at": now,
                "updated_at": now,
            }
        )

    click.echo("Seeded synthetic sample data into DynamoDB.")


if __name__ == "__main__":
    host = os.environ.get("FLASK_HOST", "127.0.0.1")
    port = int(os.environ.get("FLASK_PORT", "5000"))
    debug = os.environ.get("FLASK_DEBUG", "false").lower() == "true"
    app.run(host=host, port=port, debug=debug)
