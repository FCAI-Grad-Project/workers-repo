import os

import httpx


async def send_email(client: httpx.AsyncClient, to: str, subject: str, html: str, text: str, from_email: str, from_name: str) -> None:
    token = os.environ["MAILTRAP_TOKEN"]
    inbox_id = os.environ["MAILTRAP_INBOX_ID"]

    payload = {
        "from": {"email": from_email, "name": from_name},
        "to": to,
        "subject": subject,
    }
    if html:
        payload["html"] = html
    if text:
        payload["text"] = text

    response = await client.post(
        f"https://sandbox.api.mailtrap.io/api/send/{inbox_id}",
        json=payload,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    if not response.is_success:
        raise Exception(f"Mailtrap {response.status_code}: {response.text}")
    response.raise_for_status()
