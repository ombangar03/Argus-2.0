# Remember these three properties
# - response.status_code → Did the request succeed?
# - response.headers → What type of content did the server return?
# - response.content → What data did the server return?
import httpx


MAX_DOWNLOAD_SIZE = 20 * 1024 * 1024


async def download_pdf(pdf_url: str) -> bytes:
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:

            async with client.stream("GET", pdf_url) as response:
                response.raise_for_status()
            
                content_type = response.headers.get("content-type", "")
                content_type = content_type.split(";")[0].strip().lower()

                if content_type != "application/pdf":
                    raise ValueError("URL did not return a PDF.")

                download_data = bytearray()

                async for chunk in response.aiter_bytes():

                    if len(download_data)  + len(chunk) > MAX_DOWNLOAD_SIZE:
                        raise ValueError("PDF exceeds maximum allowed size of 20 MB.")

                    download_data.extend(chunk)

                

            if not download_data:
                raise ValueError("Downloaded PDF is empty.")

            return bytes(download_data)
            # This converts the bytearray into bytes, matching the function's expected return type.

    except httpx.RequestError as error:
        raise RuntimeError(
            f"Unable to download PDF due to network error: {error}"
        ) from error