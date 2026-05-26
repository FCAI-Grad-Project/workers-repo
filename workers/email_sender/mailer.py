import os

import httpx


async def send_email(client: httpx.AsyncClient, to: str, subject: str, html: str, text: str) -> None:
    token = os.environ["MAILTRAP_TOKEN"]
    inbox_id = os.environ["MAILTRAP_INBOX_ID"]

    payload = {
        "from": {"email": "noreply@example.com", "name": "App"},
        "to": [{"email": to}],
        "subject": subject,
        "html": html,
        "text": text,
    }

    response = await client.post(
        f"https://sandbox.api.mailtrap.io/api/send/{inbox_id}",
        json=payload,
        headers={"Authorization": f"Bearer {token}"},
    )
    response.raise_for_status()
