# 1. Listen to queue:preprocessor:documents.
# 2. Receive document requests.
# 3. Parse the JSON payload.
# 4. Validate it using DocumentRequest.
# 5. Pass the request to the extraction pipeline.
# 6. Acknowledge the Redis message after successful processing.

from uuid import uuid4

