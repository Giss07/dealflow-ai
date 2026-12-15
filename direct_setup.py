"""
One-time setup for Email Agent (direct offers). Run on your Mac:

  python3 direct_setup.py signin        Google sign-in as you (opens the browser);
                                        saves gmail_token.json (git-ignored)
  python3 direct_setup.py create-sheet  creates "My Direct Offers" in your Drive,
                                        shares it with the DealFlow service account,
                                        prints its id (→ DIRECT_OFFERS_SHEET_ID)
  python3 direct_setup.py create-wholesaler-sheet
                                        creates "Wholesaler Deals" (tabs Deals, Wholesalers)
                                        the same way (→ WHOLESALER_DEALS_SHEET_ID)
  python3 direct_setup.py check         who is signed in, and whether the sheets are reachable

Uses client_secret.json (the "installed app" OAuth client of the dealflow-sheets
Google Cloud project). Prints no secrets.
"""

import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))


def signin():
    from google_auth_oauthlib.flow import InstalledAppFlow
    import gmail_user
    flow = InstalledAppFlow.from_client_secrets_file(os.path.join(HERE, "client_secret.json"), gmail_user.SCOPES)
    creds = flow.run_local_server(port=0, prompt="consent", access_type="offline",
                                  authorization_prompt_message="Opening Google sign-in in your browser…",
                                  success_message="DealFlow is connected to your Gmail. You can close this tab.")
    with open(gmail_user.TOKEN_FILE, "w") as f:
        f.write(creds.to_json())
    os.chmod(gmail_user.TOKEN_FILE, 0o600)
    print("Signed in as", gmail_user.owner_address(), "— token saved to gmail_token.json")


def create_sheet():
    import gmail_user
    import direct_offers
    sa = json.load(open(os.path.join(HERE, "dealflow-sheets-b59dc0c02384.json")))["client_email"]
    sid = gmail_user.create_sheet_in_drive(direct_offers.SHEET_TITLE, [("Direct_Offers", direct_offers.HEADER)], sa)
    print("Created", direct_offers.SHEET_TITLE, "— shared with", sa)
    print("DIRECT_OFFERS_SHEET_ID=" + sid)
    print("https://docs.google.com/spreadsheets/d/" + sid)


def create_wholesaler_sheet():
    import gmail_user
    import wholesaler_deals as wd
    sa = json.load(open(os.path.join(HERE, "dealflow-sheets-b59dc0c02384.json")))["client_email"]
    sid = gmail_user.create_sheet_in_drive(wd.SHEET_TITLE, wd.TABS, sa)
    print("Created", wd.SHEET_TITLE, "— shared with", sa)
    print("WHOLESALER_DEALS_SHEET_ID=" + sid)
    print("https://docs.google.com/spreadsheets/d/" + sid)


def check():
    import gmail_user
    import direct_offers
    print("Gmail:", gmail_user.owner_address() if gmail_user.connected() else "not connected")
    import wholesaler_deals
    for mod in (direct_offers, wholesaler_deals):
        if mod.sheet_id():
            s, base = mod._session()
            meta = mod._check(s.get(base, params={"fields": "properties.title"}))
            print("Sheet reachable by the service account:", meta["properties"]["title"])


if __name__ == "__main__":
    from dotenv import load_dotenv
    load_dotenv(os.path.join(HERE, ".env"))
    {"signin": signin, "create-sheet": create_sheet, "create-wholesaler-sheet": create_wholesaler_sheet,
     "check": check}[sys.argv[1]]()
