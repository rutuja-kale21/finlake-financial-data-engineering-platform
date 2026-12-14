
import logging

from ingestion.alpha_vantage_api import extract_stock_data
from ingestion.sec_edgar_api import extract_company_facts
from ingestion.world_bank_api import extract_all_indicators
from ingestion.bronze_loader import save_to_bronze


def run_pipeline():

    logging.basicConfig(level=logging.INFO)

    print("Starting FinLake Pipeline")

    # 1. Stock market data
    stock_data = extract_stock_data("IBM")

    save_to_bronze(
        stock_data,
        "alpha_vantage",
        "stock_prices"
    )

    # 2. Company financial data
    company_data = extract_company_facts()

    save_to_bronze(
        company_data,
        "sec_edgar",
        "company_facts"
    )

    # 3. Economic indicators
    economic_data = extract_all_indicators()

    save_to_bronze(
        economic_data,
        "world_bank",
        "economic_indicators"
    )

    print("\nFinLake ingestion completed!")


if __name__ == "__main__":

    run_pipeline()
