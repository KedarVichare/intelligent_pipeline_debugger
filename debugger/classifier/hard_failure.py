"""
Pre-categorise a DAG task failure into one of six buckets so the LLM gets a
pre-framed analysis context instead of having to infer the category from a
raw stack trace.
"""
from __future__ import annotations

import re

from ..common.types import FailureClass


_PATTERNS = [
    (FailureClass.SCHEMA_MISMATCH, [
        r"unknown column", r"no such column", r"column .* not found",
        r"missing column", r"key.*not.*in.*index", r"column does not exist",
        r"schema mismatch",
    ]),
    (FailureClass.TYPE_MISMATCH, [
        r"could not convert", r"cannot cast", r"invalid literal",
        r"value error: could not", r"unsupported operand type",
        r"convert.*string.*to.*float", r"unable to parse",
    ]),
    (FailureClass.NULL_CONSTRAINT, [
        r"null value", r"non-null constraint", r"violates not.null",
        r"got null", r"cannot be null",
    ]),
    (FailureClass.CONNECTION_FAILURE, [
        r"connection refused", r"timeout", r"unable to connect",
        r"no route to host", r"dns lookup failed", r"file not found",
        r"no such file or directory", r"unreachable",
    ]),
    (FailureClass.TRANSFORM_ERROR, [
        r"compilation error", r"runtime error in", r"sql.*syntax",
        r"dbt.*error", r"failed to run model",
    ]),
    (FailureClass.RESOURCE_EXHAUSTION, [
        r"out of memory", r"oom", r"memory exhausted", r"disk full",
        r"no space left", r"too many open files",
    ]),
]


def classify(exception_message: str, traceback: str = "") -> str:
    blob = f"{exception_message}\n{traceback}".lower()
    for cls, patterns in _PATTERNS:
        for pat in patterns:
            if re.search(pat, blob):
                return cls.value
    return FailureClass.UNKNOWN.value


def explain(failure_class: str) -> str:
    """Short human-readable description of a category for the dashboard/LLM."""
    return {
        FailureClass.SCHEMA_MISMATCH.value: "expected column missing or renamed in source data",
        FailureClass.TYPE_MISMATCH.value: "value couldn't be coerced into the declared type",
        FailureClass.NULL_CONSTRAINT.value: "non-null column received NULL",
        FailureClass.CONNECTION_FAILURE.value: "source/sink unreachable (file missing, network out, credential dead)",
        FailureClass.TRANSFORM_ERROR.value: "dbt model or SQL compilation/runtime error",
        FailureClass.RESOURCE_EXHAUSTION.value: "out of memory or disk space",
        FailureClass.UNKNOWN.value: "uncategorised exception — review the stack trace",
    }.get(failure_class, "unknown category")
