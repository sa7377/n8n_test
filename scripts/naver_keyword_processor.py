#!/usr/bin/env python3
"""
NAVER Keyword Processor
-----------------------

This CLI script reads a JSON payload describing seed keywords and configuration,
fetches related keywords via the NAVER SearchAd API, augments them with monthly
trend data from the NAVER DataLab API, and writes the enriched dataset back to
disk as JSON.

Usage:
    python3 naver_keyword_processor.py <input_json_path> <output_json_path>

Input JSON structure:
{
  "seedKeywords": ["키워드1", "키워드2", ...],
  "monthsToFetch": 12,
  "maxRelatedKeywords": 20,
  "trendBatchSize": 5
}

API credentials are read from environment variables but fall back to inline
defaults for quick testing. Override them with secure values before production:
  NAVER_AD_API_KEY
  NAVER_AD_SECRET_KEY
  NAVER_AD_CUSTOMER_ID
  NAVER_DATALAB_CLIENT_ID
  NAVER_DATALAB_CLIENT_SECRET
"""

from __future__ import annotations

import base64
import calendar
import hmac
import hashlib
import json
import os
import sys
import time
from dataclasses import dataclass
from datetime import date
from typing import Dict, Iterable, List, Tuple
from urllib import error, parse, request


DEFAULTS = {
    "NAVER_AD_API_KEY": "0100000000b13e81810a7ce4c6b1f6b3148ca8c304d6e8a724d1e3237f2015f7313ebbb1cc",
    "NAVER_AD_SECRET_KEY": "AQAAAACxPoGBCnzkxrH2sxSMqMMEogVOrQQW7ePyRmJMvGnbfg==",
    "NAVER_AD_CUSTOMER_ID": "1535240",
    "NAVER_DATALAB_CLIENT_ID": "sYkkuGNk6yVhhd9kYl1n",
    "NAVER_DATALAB_CLIENT_SECRET": "VAKAgs5B7c",
}

AD_API_BASE = "https://api.searchad.naver.com"
AD_API_PATH = "/keywordstool"
DATALAB_API_URL = "https://openapi.naver.com/v1/datalab/search"


@dataclass
class Config:
    seed_keywords: List[str]
    months_to_fetch: int = 12
    max_related_keywords: int = 20
    trend_batch_size: int = 5


class ConfigurationError(Exception):
    """Raised when required configuration is missing or invalid."""


def load_json(path: str) -> Dict:
    try:
        with open(path, "r", encoding="utf-8") as file_handle:
            return json.load(file_handle)
    except FileNotFoundError as exc:
        raise ConfigurationError(f"입력 파일을 찾을 수 없습니다: {path}") from exc
    except json.JSONDecodeError as exc:
        raise ConfigurationError(f"입력 JSON 파싱 실패 ({path}): {exc}") from exc


def get_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if value:
        return value
    return DEFAULTS.get(name, "")


def decode_secret(secret: str) -> bytes:
    try:
        return base64.b64decode(secret)
    except Exception:
        return secret.encode("utf-8")


def unique_preserve_order(values: Iterable[str]) -> List[str]:
    seen = set()
    result = []
    for value in values:
        text = (value or "").strip()
        if text and text not in seen:
            seen.add(text)
            result.append(text)
    return result


def resolve_month_window(months: int) -> Tuple[List[str], str, str]:
    today = date.today()
    end_year = today.year
    end_month = today.month - 1
    if end_month == 0:
        end_month = 12
        end_year -= 1
    end_last_day = calendar.monthrange(end_year, end_month)[1]
    end_date = date(end_year, end_month, end_last_day)

    window: List[Tuple[int, int]] = []
    year = end_year
    month = end_month
    for _ in range(months):
        window.append((year, month))
        month -= 1
        if month == 0:
            month = 12
            year -= 1
    window.reverse()

    start_year, start_month = window[0]
    start_date = date(start_year, start_month, 1)

    month_keys = [f"{y}-{m:02d}" for y, m in window]
    return month_keys, start_date.isoformat(), end_date.isoformat()


def ad_request(
    seed_keyword: str,
    api_key: str,
    secret_bytes: bytes,
    customer_id: str,
) -> List[Dict]:
    timestamp = str(int(time.time() * 1000))
    message = f"{timestamp}.GET.{AD_API_PATH}"
    signature = base64.b64encode(
        hmac.new(secret_bytes, message.encode("utf-8"), hashlib.sha256).digest()
    ).decode("utf-8")

    params = {
        "hintKeywords": seed_keyword,
        "showDetail": "1",
    }
    query = parse.urlencode(params, safe=",")
    url = f"{AD_API_BASE}{AD_API_PATH}?{query}"

    headers = {
        "X-Timestamp": timestamp,
        "X-API-KEY": api_key,
        "X-Customer": customer_id,
        "X-Signature": signature,
        "Accept": "application/json",
    }

    req = request.Request(url=url, headers=headers, method="GET")
    try:
        with request.urlopen(req, timeout=30) as response:
            payload = response.read().decode("utf-8")
            data = json.loads(payload)
            return data.get("keywordList", [])
    except error.HTTPError as http_err:
        detail = http_err.read().decode("utf-8", errors="ignore")
        raise RuntimeError(
            f"NAVER 검색광고 API 오류 ({http_err.code}) 키워드 '{seed_keyword}': {detail}"
        ) from http_err
    except Exception as exc:
        raise RuntimeError(
            f"NAVER 검색광고 API 호출 실패 키워드 '{seed_keyword}': {exc}"
        ) from exc


def chunked(sequence: List[str], size: int) -> Iterable[List[str]]:
    for index in range(0, len(sequence), size):
        yield sequence[index : index + size]


def datalab_request(
    batch: List[str],
    start_date: str,
    end_date: str,
    month_keys: List[str],
    client_id: str,
    client_secret: str,
) -> Dict[str, Dict[str, float]]:
    if not batch:
        return {}

    body = {
        "startDate": start_date,
        "endDate": end_date,
        "timeUnit": "month",
        "keywordGroups": [
            {
                "groupName": keyword,
                "keywords": [keyword],
            }
            for keyword in batch
        ],
    }

    headers = {
        "X-Naver-Client-Id": client_id,
        "X-Naver-Client-Secret": client_secret,
        "Content-Type": "application/json",
        "Accept": "application/json",
    }

    req = request.Request(
        url=DATALAB_API_URL,
        headers=headers,
        data=json.dumps(body).encode("utf-8"),
        method="POST",
    )

    try:
        with request.urlopen(req, timeout=30) as resp:
            payload = resp.read().decode("utf-8")
            response = json.loads(payload)
    except error.HTTPError as http_err:
        detail = http_err.read().decode("utf-8", errors="ignore")
        raise RuntimeError(
            f"NAVER DataLab API 오류 ({http_err.code}): {detail}"
        ) from http_err
    except Exception as exc:
        raise RuntimeError(f"NAVER DataLab API 호출 실패: {exc}") from exc

    results = {}
    for entry in response.get("results", []):
        group_name = entry.get("title") or entry.get("groupName") or ""
        keyword = group_name or entry.get("keyword") or entry.get("keywords", [""])[0]
        if not keyword:
            continue
        data_points = entry.get("data", [])
        trend = {month: 0.0 for month in month_keys}
        for point in data_points:
            period = str(point.get("period", ""))[:7]
            ratio_raw = point.get("ratio", 0)
            try:
                ratio_value = float(ratio_raw)
            except Exception:
                ratio_value = 0.0
            if period in trend:
                trend[period] = ratio_value
        results[keyword] = trend
    return results


def load_config(path: str) -> Config:
    data = load_json(path)
    seed_keywords = data.get("seedKeywords") or []
    if not seed_keywords:
        raise ConfigurationError("시드 키워드가 입력 JSON에 없습니다 (seedKeywords).")

    months_to_fetch = int(data.get("monthsToFetch", 12))
    max_related_keywords = int(data.get("maxRelatedKeywords", 20))
    trend_batch_size = max(1, int(data.get("trendBatchSize", 5)))

    return Config(
        seed_keywords=unique_preserve_order(seed_keywords),
        months_to_fetch=months_to_fetch,
        max_related_keywords=max_related_keywords,
        trend_batch_size=trend_batch_size,
    )


def validate_credentials() -> Dict[str, str]:
    api_key = get_env("NAVER_AD_API_KEY")
    secret_key = get_env("NAVER_AD_SECRET_KEY")
    customer_id = get_env("NAVER_AD_CUSTOMER_ID")
    datalab_client_id = get_env("NAVER_DATALAB_CLIENT_ID")
    datalab_client_secret = get_env("NAVER_DATALAB_CLIENT_SECRET")

    missing = [
        name
        for name, value in {
            "NAVER_AD_API_KEY": api_key,
            "NAVER_AD_SECRET_KEY": secret_key,
            "NAVER_AD_CUSTOMER_ID": customer_id,
            "NAVER_DATALAB_CLIENT_ID": datalab_client_id,
            "NAVER_DATALAB_CLIENT_SECRET": datalab_client_secret,
        }.items()
        if not value
    ]
    if missing:
        raise ConfigurationError(
            f"NAVER API 자격 증명이 누락되었습니다: {', '.join(missing)}"
        )

    return {
        "api_key": api_key,
        "secret_bytes": decode_secret(secret_key),
        "customer_id": customer_id,
        "datalab_client_id": datalab_client_id,
        "datalab_client_secret": datalab_client_secret,
    }


def ensure_directory(path: str) -> None:
    directory = os.path.dirname(path)
    if directory and not os.path.exists(directory):
        os.makedirs(directory, exist_ok=True)


def main() -> None:
    if len(sys.argv) < 3:
        raise ConfigurationError(
            "사용법: python3 naver_keyword_processor.py <input_json_path> <output_json_path>"
        )

    input_path = sys.argv[1]
    output_path = sys.argv[2]

    config = load_config(input_path)
    credentials = validate_credentials()

    month_keys, start_date, end_date = resolve_month_window(config.months_to_fetch)

    related_rows: List[Dict] = []
    warnings: List[str] = []

    for seed in config.seed_keywords:
        keyword_list = []
        try:
            keyword_list = ad_request(
                seed,
                credentials["api_key"],
                credentials["secret_bytes"],
                credentials["customer_id"],
            )
        except RuntimeError as exc:
            warnings.append(str(exc))
            continue

        if not keyword_list:
            warnings.append(f"연관 키워드 없음: {seed}")
            continue

        for entry in keyword_list[: config.max_related_keywords]:
            monthly_pc = float(entry.get("monthlyPcQcCnt") or 0)
            monthly_mobile = float(entry.get("monthlyMobileQcCnt") or 0)
            related_rows.append(
                {
                    "seedKeyword": seed,
                    "relatedKeyword": (entry.get("relKeyword") or "").strip(),
                    "monthlyPcQcCnt": monthly_pc,
                    "monthlyMobileQcCnt": monthly_mobile,
                    "monthlyTotalQcCnt": monthly_pc + monthly_mobile,
                    "competitionIndex": entry.get("compIdx"),
                    "avgPcClkCnt": entry.get("avgPcClkCnt"),
                    "avgMobileClkCnt": entry.get("avgMobileClkCnt"),
                    "avgPcCtr": entry.get("avgPcCtr"),
                    "avgMobileCtr": entry.get("avgMobileCtr"),
                }
            )

    if not related_rows:
        raise RuntimeError("NAVER 검색광고 API에서 연관 키워드를 가져오지 못했습니다.")

    related_keywords = unique_preserve_order(
        row.get("relatedKeyword", "") for row in related_rows if row.get("relatedKeyword")
    )

    trend_data: Dict[str, Dict[str, float]] = {}
    for batch in chunked(related_keywords, config.trend_batch_size):
        try:
            response = datalab_request(
                batch,
                start_date,
                end_date,
                month_keys,
                credentials["datalab_client_id"],
                credentials["datalab_client_secret"],
            )
            trend_data.update(response)
        except RuntimeError as exc:
            warnings.append(str(exc))

    output_rows: List[Dict] = []
    for row in related_rows:
        keyword = row.get("relatedKeyword")
        if not keyword:
            continue
        trend_map = trend_data.get(keyword, {month: 0.0 for month in month_keys})
        ratios = [float(trend_map.get(month, 0.0)) for month in month_keys]
        if ratios:
            total = sum(ratios)
            average = round(total / len(ratios), 2)
            trend_min = min(ratios)
            trend_max = max(ratios)
            start_ratio = ratios[0]
            end_ratio = ratios[-1]
            change = round(end_ratio - start_ratio, 2)
            change_pct = (
                round((end_ratio - start_ratio) / start_ratio * 100, 2)
                if start_ratio
                else None
            )
        else:
            average = trend_min = trend_max = change = 0.0
            change_pct = None

        row_output = {
            **row,
            "trendStartDate": start_date,
            "trendEndDate": end_date,
            "trendAverage": average,
            "trendMin": trend_min,
            "trendMax": trend_max,
            "trendChange": change,
            "trendChangePct": change_pct,
        }
        for month in month_keys:
            row_output[f"trend_{month}"] = trend_map.get(month, 0.0)

        if warnings:
            row_output["warnings"] = " | ".join(warnings)

        output_rows.append(row_output)

    ensure_directory(output_path)
    with open(output_path, "w", encoding="utf-8") as file_handle:
        json.dump(output_rows, file_handle, ensure_ascii=False)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # pylint: disable=broad-except
        sys.stderr.write(json.dumps({"error": str(exc)}, ensure_ascii=False))
        sys.exit(1)
