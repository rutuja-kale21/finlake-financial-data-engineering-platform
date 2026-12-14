
import requests
import logging

BASE_URL = "https://api.worldbank.org/v2/country/USA/indicator"

INDICATORS = {
    "GDP": "NY.GDP.MKTP.CD",
    "INFLATION": "FP.CPI.TOTL.ZG",
    "UNEMPLOYMENT": "SL.UEM.TOTL.ZS"
}


def extract_indicator(name, indicator_code):

    url = f"{BASE_URL}/{indicator_code}"

    params = {
        "format": "json",
        "per_page": 100
    }

    response = requests.get(
        url,
        params=params,
        timeout=60
    )

    response.raise_for_status()

    data = response.json()

    if not isinstance(data, list) or len(data) < 2:
        raise ValueError(f"Invalid response for {name}")

    records = data[1] or []

    print(f"{name}: {len(records)} records")

    return records


def extract_all_indicators():

    result = {}

    for name, code in INDICATORS.items():

        result[name] = extract_indicator(name, code)

    return result


if __name__ == "__main__":

    data = extract_all_indicators()

    print("World Bank extraction completed")
