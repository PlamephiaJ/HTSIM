#!/usr/bin/env python3
"""Send a Gmail notification using notify.ini beside this script.

    [gmail]
    address = you@gmail.com
    app_password = xxxx xxxx xxxx xxxx
    # Optional: to = another@example.com
"""

import argparse
import configparser
from email.message import EmailMessage
from pathlib import Path
import smtplib
import ssl
import sys


CONFIG = Path(__file__).resolve().with_name("notify.ini")


def notify(subject: str, body: str) -> None:
    config = configparser.ConfigParser(interpolation=None)
    with CONFIG.open(encoding="utf-8") as file:
        config.read_file(file)
    gmail = config["gmail"]
    sender = gmail["address"]
    password = "".join(gmail["app_password"].split())
    if not sender or not password:
        raise ValueError("address and app_password are required")

    message = EmailMessage()
    message["From"] = sender
    message["To"] = gmail.get("to") or sender
    message["Subject"] = subject
    message.set_content(body)

    with smtplib.SMTP_SSL(
        "smtp.gmail.com", 465, context=ssl.create_default_context(), timeout=20
    ) as smtp:
        smtp.login(sender, password)
        smtp.send_message(message)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Send a Gmail notification.")
    parser.add_argument("subject")
    parser.add_argument("body")
    args = parser.parse_args()
    try:
        notify(args.subject, args.body)
    except (configparser.Error, KeyError):
        sys.exit(f"Check {CONFIG} for [gmail], address and app_password.")
    except smtplib.SMTPAuthenticationError:
        sys.exit(f"Gmail authentication failed. Check the app password in {CONFIG}.")
    except (OSError, ValueError) as error:
        sys.exit(f"Notification failed: {error}")
