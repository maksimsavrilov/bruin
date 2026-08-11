"""@bruin

name: ingestion.trips
connection: duckdb-default

materialization:
  type: table
  strategy: append
image: python:3.11

secrets:
  - key: duckdb-default
    inject_as: duckdb-default

columns:
  - name: trip_id
    type: string
    description: Unique identifier for the trip

@bruin"""

import io
import json
import os
import hashlib
from datetime import datetime, date

from dateutil.relativedelta import relativedelta
import pandas as pd
import requests


def _parse_date(value: str) -> date:
    if not value:
        raise ValueError("BRUIN_START_DATE and BRUIN_END_DATE must be provided")
    return datetime.strptime(value, "%Y-%m-%d").date()


def _normalize_taxi_types(vars_json: str) -> list[str]:
    if not vars_json:
        return ["yellow"]

    variables = json.loads(vars_json)
    taxi_types = variables.get("taxi_types")
    if not taxi_types:
        return ["yellow"]

    if not isinstance(taxi_types, list):
        raise ValueError("BRUIN_VARS.taxi_types must be an array of strings")

    normalized = [str(value).strip() for value in taxi_types if str(value).strip()]
    if not normalized:
        raise ValueError("BRUIN_VARS.taxi_types must contain at least one taxi type")
    return normalized


def _month_range(start: date, end: date):
    current = date(start.year, start.month, 1)
    last = date(end.year, end.month, 1)
    while current <= last:
        yield current
        current = (current + relativedelta(months=1)).replace(day=1)


def _build_endpoints(start_date: date, end_date: date, taxi_types: list[str]) -> list[tuple[str, str]]:
    base_url = "https://d37ci6vzurychx.cloudfront.net/trip-data"
    endpoints = []
    for taxi_type in taxi_types:
        for month in _month_range(start_date, end_date):
            month_str = month.strftime("%Y-%m")
            url = f"{base_url}/{taxi_type}_tripdata_{month_str}.parquet"
            endpoints.append((taxi_type, url))
    return endpoints


def _load_parquet(url: str) -> pd.DataFrame:
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    return pd.read_parquet(io.BytesIO(response.content))


def _build_trip_id(df: pd.DataFrame) -> pd.Series:
    candidate_groups = [
        ["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID", "trip_distance", "fare_amount"],
        ["pickup_datetime", "dropoff_datetime", "pickup_location_id", "dropoff_location_id", "trip_distance", "fare_amount"],
    ]

    for keys in candidate_groups:
        if all(key in df.columns for key in keys):
            source = df[keys].fillna("").astype(str).agg("|".join, axis=1)
            return source.apply(lambda value: hashlib.sha256(value.encode("utf-8")).hexdigest())

    source = df.fillna("").astype(str).agg("|".join, axis=1)
    return source.apply(lambda value: hashlib.sha256(value.encode("utf-8")).hexdigest())


def materialize() -> pd.DataFrame:
    start_date = _parse_date(os.getenv("BRUIN_START_DATE", ""))
    end_date = _parse_date(os.getenv("BRUIN_END_DATE", ""))
    if end_date < start_date:
        raise ValueError("BRUIN_END_DATE must be greater than or equal to BRUIN_START_DATE")

    taxi_types = _normalize_taxi_types(os.getenv("BRUIN_VARS", ""))
    endpoints = _build_endpoints(start_date, end_date, taxi_types)
    if not endpoints:
        raise ValueError("No taxi types or date window were provided for ingestion")

    frames = []
    for taxi_type, url in endpoints:
        dataframe = _load_parquet(url)
        dataframe["source_taxi_type"] = taxi_type
        dataframe["source_month"] = url.split("_")[-1].replace(".parquet", "")
        dataframe["extracted_at"] = datetime.utcnow()

        if "trip_id" not in dataframe.columns:
            dataframe["trip_id"] = _build_trip_id(dataframe)

        frames.append(dataframe)

    if not frames:
        raise ValueError("No data was loaded for the requested taxi types and date range")

    return pd.concat(frames, ignore_index=True)
