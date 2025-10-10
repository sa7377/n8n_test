#!/usr/bin/env python3
"""
NAVER Keyword Processor
-----------------------

This CLI script reads a JSON payload describing seed keywords and configuration,
fetches related keywords via the NAVER SearchAd API, augments them with monthly
trend data from the NAVER DataLab API, and writes the enriched dataset back to
disk as JSON.

Usage examples:
    python3 naver_keyword_processor.py \
        --seedKeywords "키워드1,키워드2" \
        --monthsToFetch 12 \
        --maxRelatedKeywords 20 \
        --trendBatchSize 5 \
        --output ./result.json

    python3 naver_keyword_processor.py --input-json ./config.json --output ./result.json

Input JSON structure (when using --input-json):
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

import argparse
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
from email.utils import parsedate_to_datetime
from typing import Dict, Iterable, List, Mapping, Sequence, Tuple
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
_SERVER_TIME_OFFSET_SECONDS: float | None = None


@dataclass
class Config:
    seed_keywords: List[str]
    months_to_fetch: int = 12
    max_related_keywords: int = 20
    trend_batch_size: int = 5
    ad_request_delay: float = 0.0
    datalab_request_delay: float = 0.0
    max_retries: int = 3


class ConfigurationError(Exception):
    """Raised when required configuration is missing or invalid."""


class RateLimitError(RuntimeError):
    """Raised when the API signals a rate limit and provides a wait duration."""

    def __init__(self, message: str, wait_seconds: float):
        super().__init__(message)
        self.wait_seconds = wait_seconds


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


def decode_secret(secret: str) -> List[bytes]:
    candidates: List[bytes] = []
    if not secret:
        return [b""]

    raw_bytes = secret.encode("utf-8")
    candidates.append(raw_bytes)

    try:
        decoded = base64.b64decode(secret)
        if decoded and decoded not in candidates:
            candidates.append(decoded)
    except Exception:
        pass

    return candidates


def parse_numeric(value, default: float = 0.0) -> float:
    """Convert API string fields like '< 10' into floats without raising."""
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return float(value)

    text = str(value).strip()
    if not text:
        return default

    cleaned = text.replace(",", "")
    if cleaned.startswith(("<", ">", "≤", "≥")):
        cleaned = cleaned[1:].strip()

    try:
        return float(cleaned)
    except ValueError:
        return default


def unique_preserve_order(values: Iterable[str]) -> List[str]:
    seen = set()
    result = []
    for value in values:
        text = (value or "").strip()
        if text and text not in seen:
            seen.add(text)
            result.append(text)
    return result


def parse_seed_keywords_arg(value: str) -> List[str]:
    text = (value or "").strip()
    if not text:
        raise argparse.ArgumentTypeError("seedKeywords 값이 비어 있습니다.")

    if text.startswith("["):
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise argparse.ArgumentTypeError(
                "seedKeywords JSON 배열을 파싱할 수 없습니다. 예: '[\"키워드1\",\"키워드2\"]'"
            ) from exc
        if not isinstance(data, list) or not all(isinstance(item, str) for item in data):
            raise argparse.ArgumentTypeError(
                "seedKeywords 값은 문자열 리스트(JSON 배열)이어야 합니다."
            )
        return data

    items = [part.strip() for part in text.split(",") if part.strip()]
    if not items:
        raise argparse.ArgumentTypeError(
            "seedKeywords 값은 쉼표로 구분된 문자열 또는 JSON 배열이어야 합니다."
        )
    return items


def parse_arguments(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="NAVER 검색광고 및 데이터랩 API를 이용해 키워드 트렌드를 수집합니다."
    )
    parser.add_argument(
        "--input-json",
        help="설정을 담은 입력 JSON 파일 경로. 제공하면 파일 값을 기본으로 사용합니다.",
    )
    parser.add_argument(
        "--seedKeywords",
        dest="seed_keywords",
        type=parse_seed_keywords_arg,
        help='쉼표로 구분된 시드 키워드 문자열 또는 JSON 배열. 예: "키워드1,키워드2"',
    )
    parser.add_argument(
        "--monthsToFetch",
        dest="months_to_fetch",
        type=int,
        help="조회할 월 개수 (기본값 12).",
    )
    parser.add_argument(
        "--maxRelatedKeywords",
        dest="max_related_keywords",
        type=int,
        help="시드 키워드별 최대 연관 키워드 수 (기본값 20).",
    )
    parser.add_argument(
        "--trendBatchSize",
        dest="trend_batch_size",
        type=int,
        help="NAVER DataLab API 호출 시 묶어서 보낼 키워드 수 (기본값 5).",
    )
    parser.add_argument(
        "--adRequestDelay",
        dest="ad_request_delay",
        type=float,
        default=1.5,
        help="각 검색광고 API 호출 사이에 대기할 시간(초).",
    )
    parser.add_argument(
        "--datalabRequestDelay",
        dest="datalab_request_delay",
        type=float,
        default=0.5,
        help="DataLab API 호출 사이에 대기할 시간(초).",
    )
    parser.add_argument(
        "--maxRetries",
        dest="max_retries",
        type=int,
        default=4,
        help="429 응답 등을 만났을 때 재시도할 최대 횟수 (기본값 3).",
    )
    parser.add_argument(
        "--output",
        "-o",
        dest="output_path",
        help="결과 JSON을 저장할 경로. 지정하지 않으면 stdout으로 출력합니다.",
    )
    args = parser.parse_args(argv)

    if not args.input_json and args.seed_keywords is None:
        parser.error("--input-json 또는 --seedKeywords 중 하나를 반드시 지정해야 합니다.")

    return args


def config_from_args(args: argparse.Namespace) -> Config:
    if args.input_json:
        config = load_config(args.input_json)
    else:
        config = Config(
            seed_keywords=[],
            months_to_fetch=12,
            max_related_keywords=20,
            trend_batch_size=5,
        )

    if args.seed_keywords is not None:
        config.seed_keywords = unique_preserve_order(args.seed_keywords)

    if args.months_to_fetch is not None:
        config.months_to_fetch = int(args.months_to_fetch)

    if args.max_related_keywords is not None:
        config.max_related_keywords = int(args.max_related_keywords)

    if args.trend_batch_size is not None:
        config.trend_batch_size = max(1, int(args.trend_batch_size))

    if args.ad_request_delay is not None:
        config.ad_request_delay = max(0.0, float(args.ad_request_delay))

    if args.datalab_request_delay is not None:
        config.datalab_request_delay = max(0.0, float(args.datalab_request_delay))

    if args.max_retries is not None:
        config.max_retries = max(0, int(args.max_retries))

    if not config.seed_keywords:
        raise ConfigurationError("시드 키워드를 최소 한 개 이상 제공해야 합니다.")

    return config


def seed_variants(seed: str) -> List[str]:
    stripped = (seed or "").strip()
    candidates = [stripped]
    if stripped:
        compact = stripped.replace(" ", "")
        if compact:
            candidates.append(compact)
    return unique_preserve_order(candidates)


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


def resolve_server_time_offset() -> float:
    """
    Estimate the difference (in seconds) between the local clock and NAVER's server clock.
    Returns 0.0 if the offset could not be determined.
    """
    global _SERVER_TIME_OFFSET_SECONDS  # pylint: disable=global-statement
    if _SERVER_TIME_OFFSET_SECONDS is not None:
        return _SERVER_TIME_OFFSET_SECONDS

    req = request.Request(url=f"{AD_API_BASE}/", method="HEAD")
    try:
        with request.urlopen(req, timeout=5) as resp:
            date_header = resp.headers.get("Date")
    except error.HTTPError as http_err:
        date_header = http_err.headers.get("Date")
    except Exception:
        date_header = None

    if not date_header:
        _SERVER_TIME_OFFSET_SECONDS = 0.0
        return _SERVER_TIME_OFFSET_SECONDS

    try:
        server_dt = parsedate_to_datetime(date_header)
        server_ts = server_dt.timestamp()
        _SERVER_TIME_OFFSET_SECONDS = time.time() - server_ts
    except Exception:
        _SERVER_TIME_OFFSET_SECONDS = 0.0

    return _SERVER_TIME_OFFSET_SECONDS


def calculate_retry_wait(
    headers: Mapping[str, str],
    attempt: int,
    base_delay: float,
    time_offset: float = 0.0,
) -> float:
    retry_after_raw = headers.get("Retry-After")
    wait_seconds: float | None = None

    if retry_after_raw:
        retry_after_raw = retry_after_raw.strip()
        try:
            wait_seconds = float(retry_after_raw)
        except ValueError:
            try:
                dt = parsedate_to_datetime(retry_after_raw)
                target = dt.timestamp()
                wait_seconds = max(target - (time.time() - time_offset), 0.0)
            except Exception:
                wait_seconds = None

    if wait_seconds is None:
        reset_raw = headers.get("X-RateLimit-Reset")
        if reset_raw:
            try:
                reset_epoch = float(reset_raw)
                wait_seconds = max(reset_epoch - (time.time() - time_offset), 0.0)
            except Exception:
                wait_seconds = None

    if wait_seconds is None:
        exponential_backoff = min(60.0, 2.0 ** (attempt + 1))
        wait_seconds = max(base_delay, exponential_backoff, 0.5)
    else:
        wait_seconds = max(wait_seconds, base_delay, 0.5)

    return wait_seconds


def _request_keywords(
    seed_keyword: str,
    api_key: str,
    secret_bytes: bytes,
    customer_id: str,
    time_offset: float = 0.0,
) -> Tuple[List[Dict], Dict[str, str]]:
    adjusted_time = max(time.time() - time_offset, 0)
    timestamp = str(int(adjusted_time * 1000))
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
    with request.urlopen(req, timeout=30) as response:
        payload = response.read().decode("utf-8")
        data = json.loads(payload)
        headers_of_interest = {
            name: response.headers.get(name)
            for name in [
                "X-RateLimit-Remaining",
                "X-RateLimit-Limit",
                "X-RateLimit-Reset",
                "Retry-After",
            ]
        }
        header_info = {name: value for name, value in headers_of_interest.items() if value}
        return data.get("keywordList", []), header_info


def ad_request(
    seed_keyword: str,
    api_key: str,
    secret_candidates: Sequence[bytes],
    customer_id: str,
    time_offset: float = 0.0,
    attempt: int = 0,
    base_delay: float = 0.0,
) -> Tuple[List[Dict], Dict[str, str]]:
    errors: List[RuntimeError] = []

    for index, secret_bytes in enumerate(secret_candidates):
        try:
            return _request_keywords(
                seed_keyword,
                api_key,
                secret_bytes,
                customer_id,
                time_offset=time_offset,
            )
        except error.HTTPError as http_err:
            detail = http_err.read().decode("utf-8", errors="ignore")
            retry_after = http_err.headers.get("Retry-After")
            rate_remaining = http_err.headers.get("X-RateLimit-Remaining")
            extras = []
            if retry_after:
                extras.append(f"Retry-After={retry_after}")
            if rate_remaining:
                extras.append(f"X-RateLimit-Remaining={rate_remaining}")
            extra_text = f" ({', '.join(extras)})" if extras else ""
            message = (
                f"NAVER 검색광고 API 오류 ({http_err.code}) 키워드 '{seed_keyword}': "
                f"{detail}{extra_text}"
            )

            if http_err.code == 429:
                wait_seconds = calculate_retry_wait(
                    http_err.headers, attempt, base_delay, time_offset
                )
                raise RateLimitError(message, wait_seconds) from http_err

            runtime_error = RuntimeError(message)
            if (
                "invalid-signature" in detail.lower()
                and index < len(secret_candidates) - 1
            ):
                continue
            raise runtime_error from http_err
        except RateLimitError:
            raise
        except RuntimeError as exc:
            errors.append(exc)
            if (
                "invalid-signature" in str(exc).lower()
                and index < len(secret_candidates) - 1
            ):
                continue
            raise
        except Exception as exc:
            errors.append(
                RuntimeError(
                    f"NAVER 검색광고 API 호출 실패 키워드 '{seed_keyword}': {exc}"
                )
            )
            if index < len(secret_candidates) - 1:
                continue
            raise errors[-1]

    if errors:
        raise errors[-1]
    return [], {}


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
    attempt: int = 0,
    base_delay: float = 0.0,
) -> Tuple[Dict[str, Dict[str, float]], Dict[str, str]]:
    if not batch:
        return {}, {}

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

    header_info: Dict[str, str] = {}
    try:
        with request.urlopen(req, timeout=30) as resp:
            payload = resp.read().decode("utf-8")
            response = json.loads(payload)
            headers_of_interest = {
                name: resp.headers.get(name)
                for name in [
                    "X-RateLimit-Remaining",
                    "X-RateLimit-Limit",
                    "X-RateLimit-Reset",
                    "Retry-After",
                ]
            }
            header_info = {
                name: value for name, value in headers_of_interest.items() if value
            }
    except error.HTTPError as http_err:
        detail = http_err.read().decode("utf-8", errors="ignore")
        retry_after = http_err.headers.get("Retry-After")
        rate_remaining = http_err.headers.get("X-RateLimit-Remaining")
        extras = []
        if retry_after:
            extras.append(f"Retry-After={retry_after}")
        if rate_remaining:
            extras.append(f"X-RateLimit-Remaining={rate_remaining}")
        extra_text = f" ({', '.join(extras)})" if extras else ""
        message = f"NAVER DataLab API 오류 ({http_err.code}): {detail}{extra_text}"
        if http_err.code == 429:
            wait_seconds = calculate_retry_wait(http_err.headers, attempt, base_delay)
            raise RateLimitError(message, wait_seconds) from http_err
        raise RuntimeError(message) from http_err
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
            ratio_value = parse_numeric(ratio_raw)
            if period in trend:
                trend[period] = ratio_value
        results[keyword] = trend
    return results, header_info


def load_config(path: str) -> Config:
    data = load_json(path)
    seed_keywords = data.get("seedKeywords") or []
    if not seed_keywords:
        raise ConfigurationError("시드 키워드가 입력 JSON에 없습니다 (seedKeywords).")

    months_to_fetch = int(data.get("monthsToFetch", 12))
    max_related_keywords = int(data.get("maxRelatedKeywords", 20))
    trend_batch_size = max(1, int(data.get("trendBatchSize", 5)))
    ad_request_delay = float(data.get("adRequestDelay", 0.0) or 0.0)
    datalab_request_delay = float(data.get("datalabRequestDelay", 0.0) or 0.0)
    max_retries = max(0, int(data.get("maxRetries", 3)))

    return Config(
        seed_keywords=unique_preserve_order(seed_keywords),
        months_to_fetch=months_to_fetch,
        max_related_keywords=max_related_keywords,
        trend_batch_size=trend_batch_size,
        ad_request_delay=ad_request_delay,
        datalab_request_delay=datalab_request_delay,
        max_retries=max_retries,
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
        "secret_candidates": decode_secret(secret_key),
        "customer_id": customer_id,
        "datalab_client_id": datalab_client_id,
        "datalab_client_secret": datalab_client_secret,
    }


def ensure_directory(path: str) -> None:
    directory = os.path.dirname(path)
    if directory and not os.path.exists(directory):
        os.makedirs(directory, exist_ok=True)


def main() -> None:
    args = parse_arguments(sys.argv[1:])
    output_path = args.output_path

    config = config_from_args(args)
    credentials = validate_credentials()

    month_keys, start_date, end_date = resolve_month_window(config.months_to_fetch)
    time_offset = resolve_server_time_offset()

    related_rows: List[Dict] = []
    warnings: List[str] = []
    rate_log_messages: set[str] = set()

    for seed in config.seed_keywords:
        keyword_list: List[Dict] = []
        variant_used = ""
        last_error: Exception | None = None
        header_info: Dict[str, str] = {}
        for variant in seed_variants(seed):
            attempt = 0
            while attempt <= config.max_retries:
                try:
                    keyword_list, header_info = ad_request(
                        variant,
                        credentials["api_key"],
                        credentials["secret_candidates"],
                        credentials["customer_id"],
                        time_offset=time_offset,
                        attempt=attempt,
                        base_delay=config.ad_request_delay,
                    )
                    variant_used = variant
                    last_error = None
                    if variant != seed:
                        warnings.append(
                            f"시드 키워드 '{seed}'의 공백을 제거해 '{variant}'로 조회했습니다."
                        )
                    if header_info:
                        rate_message = "검색광고 API rate info: " + ", ".join(
                            f"{name}={value}" for name, value in header_info.items()
                        )
                        if rate_message not in rate_log_messages:
                            warnings.append(rate_message)
                            rate_log_messages.add(rate_message)
                    break
                except RateLimitError as exc:
                    last_error = exc
                    wait_seconds = max(exc.wait_seconds, config.ad_request_delay)
                    retry_message = (
                        f"검색광고 API rate limit: '{seed}' -> '{variant}' {wait_seconds:.1f}s 대기 후 재시도"
                    )
                    if retry_message not in rate_log_messages:
                        warnings.append(retry_message)
                        rate_log_messages.add(retry_message)
                    time.sleep(wait_seconds)
                    attempt += 1
                    continue
                except RuntimeError as exc:
                    last_error = exc
                    break
            if keyword_list:
                break
        if not keyword_list:
            if last_error:
                warnings.append(str(last_error))
            else:
                warnings.append(f"연관 키워드 없음: {seed}")
            continue

        if config.ad_request_delay:
            time.sleep(config.ad_request_delay)

        if not keyword_list:
            warnings.append(f"연관 키워드 없음: {seed}")
            continue

        for entry in keyword_list[: config.max_related_keywords]:
            monthly_pc = parse_numeric(entry.get("monthlyPcQcCnt"))
            monthly_mobile = parse_numeric(entry.get("monthlyMobileQcCnt"))
            related_rows.append(
                {
                    "seedKeyword": seed,
                    "seedKeywordVariantUsed": variant_used or seed,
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
        attempt = 0
        last_error: Exception | None = None
        success = False
        while attempt <= config.max_retries:
            try:
                response, datalab_headers = datalab_request(
                    batch,
                    start_date,
                    end_date,
                    month_keys,
                    credentials["datalab_client_id"],
                    credentials["datalab_client_secret"],
                    attempt=attempt,
                    base_delay=config.datalab_request_delay,
                )
                trend_data.update(response)
                if datalab_headers:
                    rate_message = "DataLab API rate info: " + ", ".join(
                        f"{name}={value}" for name, value in datalab_headers.items()
                    )
                    if rate_message not in rate_log_messages:
                        warnings.append(rate_message)
                        rate_log_messages.add(rate_message)
                success = True
                if config.datalab_request_delay:
                    time.sleep(config.datalab_request_delay)
                break
            except RateLimitError as exc:
                last_error = exc
                wait_seconds = max(exc.wait_seconds, config.datalab_request_delay)
                retry_message = (
                    f"DataLab API rate limit: batch size {len(batch)} {wait_seconds:.1f}s 대기 후 재시도"
                )
                if retry_message not in rate_log_messages:
                    warnings.append(retry_message)
                    rate_log_messages.add(retry_message)
                time.sleep(wait_seconds)
                attempt += 1
                continue
            except RuntimeError as exc:
                last_error = None
                warnings.append(str(exc))
                break
        if not success and isinstance(last_error, RateLimitError):
            warnings.append(str(last_error))

    output_rows: List[Dict] = []
    for row in related_rows:
        keyword = row.get("relatedKeyword")
        if not keyword:
            continue
        trend_map = trend_data.get(keyword, {month: 0.0 for month in month_keys})
        ratios = [parse_numeric(trend_map.get(month, 0.0)) for month in month_keys]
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

    json_output = json.dumps(output_rows, ensure_ascii=False)

    if args.output_path:
        ensure_directory(args.output_path)
        with open(args.output_path, "w", encoding="utf-8") as file_handle:
            file_handle.write(json_output)
    else:
        sys.stdout.write(json_output)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # pylint: disable=broad-except
        sys.stderr.write(json.dumps({"error": str(exc)}, ensure_ascii=False))
        sys.exit(1)
