import os
from email.message import EmailMessage

import aiosmtplib

async def send_email(
    to: str,
    subject: str,
    html: str,
    text: str,
    from_email: str = None,
    from_name: str = "FitBite",
):
    gmail_email = os.environ["GMAIL_EMAIL"]
    gmail_password = os.environ["GMAIL_APP_PASSWORD"]

    from_email = from_email or gmail_email

    message = EmailMessage()
    message["From"] = f"{from_name} <{from_email}>"
    message["To"] = to
    message["Subject"] = subject

    if text:
        message.set_content(text)

    if html:
        message.add_alternative(html, subtype="html")

    await aiosmtplib.send(
        message,
        hostname="smtp.gmail.com",
        port=587,
        start_tls=True,
        username=gmail_email,
        password=gmail_password,
    )
