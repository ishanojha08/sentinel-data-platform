"""Strict, declarative pipeline specifications. No user-provided shell or Python execution."""
from __future__ import annotations

import hashlib
import json
import re
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{1,49}$")
DATASET_RE = re.compile(r"^[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+$")
FIELD_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ColumnRule(StrictModel):
    name: str
    dtype: Literal["string", "integer", "decimal", "date"] = "string"
    required: bool = True
    minimum: Decimal | None = None
    maximum: Decimal | None = None

    @field_validator("name")
    @classmethod
    def safe_column(cls, value: str) -> str:
        if not FIELD_RE.fullmatch(value):
            raise ValueError("Invalid column name")
        return value

    @model_validator(mode="after")
    def check_bounds(self):
        if (self.minimum is not None or self.maximum is not None) and self.dtype not in ("integer", "decimal"):
            raise ValueError("numeric bounds require numeric column")
        if self.minimum is not None and self.maximum is not None and self.minimum > self.maximum:
            raise ValueError("minimum must be <= maximum")
        return self


class DataContract(StrictModel):
    columns: list[ColumnRule] = Field(min_length=1, max_length=100)
    unique_keys: list[str] = Field(default_factory=list, max_length=10)
    min_valid_rows: int = Field(default=1, ge=0)
    max_invalid_ratio: float = Field(default=0.0, ge=0, le=1)
    normalize_lowercase: list[str] = Field(default_factory=list)
    amount_column: str | None = None

    @model_validator(mode="after")
    def columns_consistent(self):
        names = [c.name for c in self.columns]
        if len(names) != len(set(names)):
            raise ValueError("duplicate columns")
        if not set(self.unique_keys).issubset(names):
            raise ValueError("unique keys must appear in columns")
        if not set(self.normalize_lowercase).issubset(names):
            raise ValueError("normalization columns must appear in columns")
        if self.amount_column and self.amount_column not in names:
            raise ValueError("amount_column must be a declared column")
        if self.amount_column:
            col = next(c for c in self.columns if c.name == self.amount_column)
            if col.dtype not in ("integer", "decimal"):
                raise ValueError("amount_column must be numeric")
        return self


class PipelineSpec(StrictModel):
    name: str
    team: str
    source_dataset: str
    output_dataset: str
    contract: DataContract
    schedule_interval_minutes: int | None = Field(default=None, ge=1, le=525600)
    max_attempts: int = Field(default=3, ge=1, le=10)
    retry_base_seconds: int = Field(default=2, ge=1, le=3600)
    description: str = Field(default="", max_length=1000)

    @field_validator("name", "team")
    @classmethod
    def safe_name(cls, value: str) -> str:
        if not NAME_RE.fullmatch(value):
            raise ValueError("must be lowercase letters, digits, underscores or hyphens; 2-50 characters")
        return value

    @field_validator("source_dataset", "output_dataset")
    @classmethod
    def safe_dataset(cls, value: str) -> str:
        if not DATASET_RE.fullmatch(value) or value.endswith(".csv"):
            raise ValueError("dataset names must be dotted names, e.g. raw.orders")
        return value

    @model_validator(mode="after")
    def datasets_differ(self):
        if self.source_dataset == self.output_dataset:
            raise ValueError("source and output datasets must differ")
        return self

    def sha256(self) -> str:
        raw = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(raw.encode()).hexdigest()
