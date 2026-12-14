
import requests
import logging

SEC_URL = (
    "https://data.sec.gov/api/xbrl/companyfacts/"
    "CIK0000051143.json"
)

HEADERS = {
    "User-Agent": "FinLake Data Engineering Project contact rutukale21@gmail.com",
    "Accept-Encoding": "gzip, deflate"
}


def extract_company_facts():

    logging.info("Starting SEC EDGAR extraction")

    response = requests.get(
        SEC_URL,
        headers=HEADERS,
        timeout=60
    )

    response.raise_for_status()

    data = response.json()

    if "facts" not in data:
        raise ValueError("Invalid SEC response")

    print("Company:", data["entityName"])
    print("Available taxonomies:", list(data["facts"].keys()))

    return data


if __name__ == "__main__":

    company_data = extract_company_facts()

    print("SEC extraction successful")
    print("Company:", company_data["entityName"])
