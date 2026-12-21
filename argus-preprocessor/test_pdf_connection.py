
import asyncio
import httpx

URL = "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/1795777814839.pdf"

async def main():
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.get(URL)
            print("Status:", response.status_code)
            print("Content-Type:", response.headers.get("content-type"))

    except Exception as error:
        print("Error type:", type(error).__name__)
        print("Error details:", repr(error))

asyncio.run(main())
