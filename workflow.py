import os
from dataclasses import dataclass
from urllib.parse import urlparse

import httpx
import resend
from bs4 import BeautifulSoup

from dagflows.authoring import Execution, Retry, Workflow
from dagflows.failure import EXECUTION, Fail
from dagflows.runtime import Ctx, Inputs

wf = Workflow("lead-brief")


@dataclass
class Leads:
    sites: list[str]


leads = wf.trigger("leads", event=Leads)


def read_site(site: str, wait: int) -> str:
    page = httpx.get(site, timeout=wait,
                     follow_redirects=True,
                     headers={"User-Agent": "lead-brief"})
    soup = BeautifulSoup(page.text, "html.parser")
    title = soup.title.string if soup.title else None
    about = (title or site).strip()
    meta = soup.find("meta", attrs={"name": "description"})
    if meta:
        about += "\n" + meta.get("content", "").strip()
    return about


def who_runs_email(site: str) -> str:
    domain = urlparse(site).hostname.removeprefix("www.")
    dns = httpx.get("https://dns.google/resolve",
                    params={"name": domain, "type": "MX"},
                    timeout=10).json()
    hosts = [a["data"] for a in dns.get("Answer", [])]
    names = " ".join(hosts).lower()
    if "google" in names:
        return "Google Workspace"
    if "outlook" in names:
        return "Microsoft 365"
    return names.split(" ")[-1].rstrip(".") or "no email"


def send_email(subject: str, text: str) -> None:
    resend.api_key = os.environ["RESEND_API_KEY"]
    resend.Emails.send({
        "from": "Lead brief <onboarding@resend.dev>",
        "to": os.environ["MY_EMAIL"],
        "subject": subject,
        "text": text,
    })


@wf.node(
    depends=[leads],
    execution=Execution(machine="gp-2", timeout_secs=60),
    retry=Retry(max_attempts=3),
)
def websites(leads: Leads, ctx: Ctx) -> dict[str, str]:
    last_try = ctx.attempt == 2
    ctx.log.info(f"Try {ctx.attempt + 1} of 3: reading "
                 f"{len(leads.sites)} websites")
    about = {}
    for site in leads.sites:
        try:
            about[site] = read_site(site, 10)
            ctx.log.info(f"Read {site}")
        except httpx.HTTPError:
            if not last_try:
                ctx.log.info(f"{site} didn't answer, "
                             "trying again in 5 s")
                raise Fail(
                    f"{site} didn't answer",
                    category=EXECUTION,
                    retry_after_ms=5_000,
                )
            ctx.log.info(f"{site} still didn't answer, "
                         "noting it in the brief")
            about[site] = "Site didn't answer."
    return about


@wf.node(
    depends=[leads],
    execution=Execution(machine="gp-2"),
    retry=Retry(max_attempts=3),
)
def emails(leads: Leads, ctx: Ctx) -> dict[str, str]:
    email = {}
    for site in leads.sites:
        email[site] = who_runs_email(site)
        ctx.log.info(f"{site} email: {email[site]}")
    return email


@wf.node(
    depends=[websites, emails],
    env=["RESEND_API_KEY", "MY_EMAIL"],
    retry=Retry(max_attempts=1),
)
def brief(inputs: Inputs, ctx: Ctx) -> dict:
    about = inputs["websites"].value()
    email = inputs["emails"].value()
    lines = [
        f"{site}\n{about[site]}\nEmail: {email[site]}"
        for site in about
    ]
    subject = f"Brief on {len(lines)} leads"
    ctx.log.info(f"Sending the brief on {len(lines)} leads")
    send_email(subject, "\n\n".join(lines))
    ctx.log.info("Brief sent")
    return {"leads": len(lines)}
