#!/usr/bin/env python3
"""Adds realistic mock accounts, contacts and opportunities to a Salesforce test organization.

  salesforce_mock_data.py                  adds 100 accounts with their contacts and opportunities
  salesforce_mock_data.py --accounts 500   adds 500 accounts
  salesforce_mock_data.py --dry-run        prints a sample, and changes nothing
  salesforce_mock_data.py --delete         deletes everything that this script added, after asking

Reads SALESFORCE_INSTANCE_URL, SALESFORCE_CLIENT_ID and SALESFORCE_CLIENT_SECRET from the environment or .env.
The user that the client runs as needs create (and delete) permission. Do not use it on a production organization.

Websites and email addresses end in .example, a domain reserved for examples: no message can reach a
real person, and --delete finds the records by it. Only the Python standard library is used.
"""
import argparse
import json
import os
import random
import re
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
API = "/services/data/v62.0"
BATCH = 200  # most records the API takes in one call
MARKER = "%.example"

# industry: (weight, name suffixes, typical employees, revenue per employee in USD, products sold to it)
INDUSTRIES = {
    "Technology": (18, ["Software", "Systems", "Technologies", "Labs", "Data"], 180, 210_000, ["Platform Licenses", "API Integration", "Cloud Migration"]),
    "Healthcare": (13, ["Health", "Medical Group", "Clinics", "Diagnostics"], 650, 150_000, ["Patient Analytics", "Records Integration", "Compliance Reporting"]),
    "Manufacturing": (13, ["Manufacturing", "Industries", "Components", "Fabrication"], 800, 240_000, ["Plant Monitoring", "Supply Chain Analytics", "Quality Dashboard"]),
    "Retail": (12, ["Stores", "Outfitters", "Market", "Home Goods"], 900, 190_000, ["Demand Forecasting", "Loyalty Analytics", "Inventory Sync"]),
    "Banking": (9, ["Bank", "Credit Union", "Savings"], 1100, 330_000, ["Risk Reporting", "Fraud Detection", "Data Governance"]),
    "Insurance": (7, ["Insurance", "Assurance", "Mutual"], 700, 420_000, ["Claims Analytics", "Policy Data Hub", "Actuarial Reporting"]),
    "Energy": (7, ["Energy", "Power", "Renewables"], 950, 610_000, ["Grid Monitoring", "Asset Maintenance", "Emissions Reporting"]),
    "Transportation": (7, ["Logistics", "Freight", "Shipping"], 520, 170_000, ["Route Optimization", "Fleet Tracking", "Delivery Analytics"]),
    "Construction": (5, ["Construction", "Builders", "Contracting"], 240, 260_000, ["Project Controls", "Cost Reporting", "Site Safety"]),
    "Education": (5, ["Learning", "Academy", "Institute"], 380, 95_000, ["Student Insights", "Enrollment Analytics", "Learning Platform"]),
    "Consulting": (4, ["Consulting", "Advisory", "Partners"], 90, 200_000, ["Analytics Workspace", "Team Licenses", "Data Room"]),
}
NAMES = """Harborline Fairmont Kestrel Blackwood Summerfield Lakeshore Ridgeway Ashford Copperfield Brightwater Thornbury
Whitestone Meadowbrook Larkspur Stonegate Westbrook Hawthorne Pinecrest Silverton Eastgate Foxglove Marlowe Kingsley
Birchwood Crestview Northgate Riverbend Alder Wexford Belmont Cobalt Juniper Sterling Highfield Amberley Elmhurst Quarry
Longmeadow Tidewater Greystone Hollis Beacon Vantage Arden Castell Windmere Halcyon Orchard Prescott Tamarack""".split()

# country code: (weight, first names, last names, cities as (city, state code, postal code), phone format)
# The phone numbers are in ranges reserved for fiction. India has none, so its records have no phone.
COUNTRIES = {
    "US": (50, "James Maria Robert Ashley Michael Jessica Daniel Olivia Kevin Rachel Brandon Nicole Tyler Monica Eric Denise".split(),
           "Johnson Garcia Miller Davis Rodriguez Wilson Nguyen Thompson Lee Carter Ramirez Brooks Patel Sullivan Kim Foster".split(),
           [("Chicago", "IL", "60606", "312"), ("Austin", "TX", "78701", "512"), ("Denver", "CO", "80202", "303"), ("Atlanta", "GA", "30303", "404"),
            ("Seattle", "WA", "98101", "206"), ("Boston", "MA", "02110", "617"), ("Columbus", "OH", "43215", "614")], "+1 {area}-555-01{n:02d}"),
    "GB": (14, "Oliver Charlotte Harry Emily George Sophie Callum Imogen Rhys Fiona".split(),
           "Smith Jones Taylor Evans Hughes Clarke Khan Robertson Bennett Walsh".split(),
           [("London", None, "EC2A 4NE", "20 7946"), ("Manchester", None, "M2 4WU", "161 496"), ("Leeds", None, "LS1 4AP", "113 496")], "+44 {area} 0{n:03d}"),
    "IN": (14, "Aarav Priya Rohan Ananya Vikram Sneha Arjun Kavita Rahul Meera".split(),
           "Sharma Iyer Deshmukh Reddy Kulkarni Mehta Nair Gupta Joshi Banerjee".split(),
           [("Mumbai", "MH", "400051", None), ("Pune", "MH", "411014", None), ("Bengaluru", "KA", "560001", None)], None),
    "CA": (12, "Liam Chloe Ethan Amelie Noah Sarah Lucas Megan".split(), "Tremblay Campbell Singh Roy MacDonald Chan Gagnon Fraser".split(),
           [("Toronto", "ON", "M5H 2N2", "416"), ("Vancouver", "BC", "V6C 1S4", "604"), ("Calgary", "AB", "T2P 1J9", "403")], "+1 {area}-555-01{n:02d}"),
    "AU": (10, "Jack Matilda Lachlan Zoe Cooper Isla Angus Georgia".split(), "Murphy Kelly Nguyen Anderson Ryan Mitchell Watson Papadopoulos".split(),
           [("Sydney", "NSW", "2000", "2 5550"), ("Melbourne", "VIC", "3000", "3 5550"), ("Brisbane", "QLD", "4000", "7 5550")], "+61 {area} 0{n:03d}"),
}
STREETS = ["Market Street", "King Street", "Station Road", "Commerce Drive", "Park Avenue", "Queen Street", "Mill Lane", "Victoria Road"]
TITLES = [("Chief Executive Officer", "Executive"), ("Chief Technology Officer", "Technology"), ("VP of Operations", "Operations"),
          ("Head of Data", "Technology"), ("IT Director", "Technology"), ("Finance Manager", "Finance"), ("Procurement Manager", "Procurement"),
          ("Senior Data Analyst", "Analytics"), ("Marketing Director", "Marketing"), ("Operations Manager", "Operations")]
SOURCES = ["Web", "Trade Show", "Partner", "Employee Referral", "Advertisement", "Word of mouth"]


class Salesforce:
    def __init__(self):
        settings = {}
        if (HERE / ".env").exists():
            for line in (HERE / ".env").read_text().splitlines():
                key, separator, value = line.partition("=")
                if separator and not key.startswith("#"):
                    settings[key.strip()] = value.strip()
        settings.update(os.environ)
        try:
            self.url, client, secret = (settings["SALESFORCE_" + key].rstrip("/") for key in ("INSTANCE_URL", "CLIENT_ID", "CLIENT_SECRET"))
        except KeyError as e:
            sys.exit(f"{e.args[0]} is not set in the environment or in {HERE / '.env'}")
        # Python from python.org on macOS comes without CA certificates: use those of the system
        fallback = Path("/etc/ssl/cert.pem")
        self.tls = ssl.create_default_context(cafile=fallback if not ssl.get_default_verify_paths().cafile and fallback.exists() else None)
        self.headers = {}
        form = {"grant_type": "client_credentials", "client_id": client, "client_secret": secret}
        token = self.call("POST", "/services/oauth2/token", urllib.parse.urlencode(form).encode())["access_token"]
        # Mock people can share a name and a title. This saves them where a duplicate rule only alerts, and has no effect on a rule that blocks
        self.headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json", "Sforce-Duplicate-Rule-Header": "allowSave=true"}

    def call(self, method, path, body=None):
        request = urllib.request.Request(self.url + path, body, self.headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=120, context=self.tls) as response:
                return json.load(response)
        except urllib.error.HTTPError as e:
            sys.exit(f"Salesforce answered HTTP {e.code}: {e.read().decode(errors='replace')[:500]}")
        except urllib.error.URLError as e:
            sys.exit(f"Cannot reach {self.url}: {e.reason}")

    def query(self, soql):
        page = self.call("GET", f"{API}/query?q={urllib.parse.quote(soql)}")
        records = page["records"]
        while not page["done"]:
            page = self.call("GET", page["nextRecordsUrl"])
            records += page["records"]
        return records

    def picklists(self, sobject):
        """The fields that can be set, with their active values when the field is a picklist."""
        fields = self.call("GET", f"{API}/sobjects/{sobject}/describe")["fields"]
        return {f["name"]: [v["value"] for v in f["picklistValues"] if v["active"]] for f in fields if f["createable"]}

    def create(self, sobject, records):
        """Creates the records and returns their IDs. Leaves out fields and picklist values the organization does not have."""
        fields = self.picklists(sobject)
        ids = []
        for start in range(0, len(records), BATCH):
            batch = [{"attributes": {"type": sobject}, **{k: v for k, v in record.items()
                      if v is not None and k in fields and (not fields[k] or v in fields[k])}} for record in records[start:start + BATCH]]
            ids += self.check(self.call("POST", f"{API}/composite/sobjects", json.dumps({"allOrNone": True, "records": batch}).encode()))
            print(f"  {sobject}: {len(ids)}/{len(records)}")
        return ids

    def delete(self, sobject, ids):
        for start in range(0, len(ids), BATCH):
            self.check(self.call("DELETE", f"{API}/composite/sobjects?allOrNone=true&ids={','.join(ids[start:start + BATCH])}"))
        print(f"  {sobject}: {len(ids)} deleted")

    @staticmethod
    def check(results):
        errors = [e for r in results if not r["success"] for e in r["errors"] if e["statusCode"] != "ALL_OR_NONE_OPERATION_ROLLED_BACK"]
        if any(not r["success"] for r in results):
            sys.exit(f"Salesforce rejected the batch: {errors[:3]}\nRecords of earlier batches remain. Remove them with --delete.")
        return [r["id"] for r in results]


def weighted(options):
    return random.choices(list(options), [option[0] for option in options.values()])[0]


def rounded(value, digits=2):
    """Keeps the leading digits, as people do when they estimate an amount."""
    return int(float(f"{value:.{digits - 1}e}"))


def phone(country, area):
    pattern = COUNTRIES[country][4]
    return pattern and pattern.format(area=area, n=random.randint(0, 99))


def make_account(taken):
    industry = weighted(INDUSTRIES)
    _, suffixes, typical_size, revenue_per_employee, _ = INDUSTRIES[industry]
    while True:
        name = f"{random.choice(NAMES)} {random.choice(suffixes)}"
        if name in taken:
            name = f"{random.choice(NAMES)} & {name}"
        if name not in taken:
            break
    taken.add(name)
    country = weighted(COUNTRIES)
    city, state, postal_code, area = random.choice(COUNTRIES[country][3])
    # Many small companies and a few large ones
    employees = max(5, rounded(random.lognormvariate(0, 1.1) * typical_size, 3))
    return {
        "Name": name,
        "Type": random.choices(["Customer", "Prospect", "Partner"], [50, 40, 10])[0],
        "Industry": industry,
        "NumberOfEmployees": employees,
        "AnnualRevenue": rounded(employees * revenue_per_employee * random.uniform(0.6, 1.5), 3),
        "Phone": phone(country, area),
        "Website": f"https://www.{re.sub(r'[^a-z]+', '-', name.lower())}.example",
        "BillingStreet": f"{random.randint(1, 980)} {random.choice(STREETS)}",
        "BillingCity": city,
        "BillingStateCode": state,
        "BillingPostalCode": postal_code,
        "BillingCountryCode": country,
        "AccountSource": random.choice(SOURCES),
        "Description": f"{industry} company based in {city}. Mock data.",
    }, area


def make_contacts(account, area):
    country = account["BillingCountryCode"]
    _, first_names, last_names, _, _ = COUNTRIES[country]
    domain = account["Website"].removeprefix("https://www.")
    count = random.choices([1, 2, 3, 4], [30, 35, 25, 10])[0]
    people = random.sample([(first, last) for first in first_names for last in last_names], count)
    for (first, last), (title, department) in zip(people, random.sample(TITLES, count)):
        yield {"FirstName": first, "LastName": last, "Title": title, "Department": department,
               "Email": f"{first}.{last}@{domain}".lower(), "Phone": phone(country, area), "LeadSource": account["AccountSource"],
               "MailingStreet": account["BillingStreet"], "MailingCity": account["BillingCity"], "MailingStateCode": account["BillingStateCode"],
               "MailingPostalCode": account["BillingPostalCode"], "MailingCountryCode": country}


def make_opportunities(account, stages):
    customer = account["Type"] == "Customer"
    open_stages = [stage for stage in stages if not stage.startswith("Closed")]
    products = INDUSTRIES[account["Industry"]][4]
    for number, product in enumerate(random.sample(products, random.choices([0, 1, 2, 3], [15, 40, 30, 15])[0])):
        # A customer has bought something. The others have not yet
        if customer and number == 0:
            stage = "Closed Won"
        else:
            stage = random.choice(open_stages) if random.random() < 0.65 else random.choice(["Closed Won", "Closed Lost"] if customer else ["Closed Lost"])
        days = -random.randint(5, 540) if stage.startswith("Closed") else random.randint(7, 180)
        yield {"Name": f"{account['Name']} - {product}", "StageName": stage, "CloseDate": (date.today() + timedelta(days)).isoformat(),
               "Amount": max(5_000, rounded(account["NumberOfEmployees"] ** 0.6 * random.uniform(900, 3_500))),
               "Type": "Existing Business" if customer and number else "New Business", "LeadSource": account["AccountSource"]}


def add(salesforce, count, dry_run):
    taken = {record["Name"] for record in salesforce.query("SELECT Name FROM Account")}
    stages = salesforce.picklists("Opportunity")["StageName"]
    accounts = [make_account(taken) for _ in range(count)]
    contacts = [list(make_contacts(account, area)) for account, area in accounts]
    opportunities = [list(make_opportunities(account, stages)) for account, _ in accounts]
    if dry_run:
        print(json.dumps({"account": accounts[0][0], "contacts": contacts[0], "opportunities": opportunities[0]}, indent=2, ensure_ascii=False))
        print(f"Would add {count} accounts, {sum(map(len, contacts))} contacts and {sum(map(len, opportunities))} opportunities")
        return
    ids = salesforce.create("Account", [account for account, _ in accounts])
    for sobject, groups in (("Contact", contacts), ("Opportunity", opportunities)):
        salesforce.create(sobject, [{**record, "AccountId": account_id} for account_id, group in zip(ids, groups) for record in group])


def delete(salesforce, confirmed):
    # Children first: Salesforce can refuse to delete an account that has won opportunities
    found = {sobject: [record["Id"] for record in salesforce.query(f"SELECT Id FROM {sobject} WHERE {field} LIKE '{MARKER}'")]
             for sobject, field in (("Opportunity", "Account.Website"), ("Contact", "Account.Website"), ("Account", "Website"))}
    print("Found " + ", ".join(f"{len(ids)} {sobject}" for sobject, ids in found.items()) + f" with a website that ends in {MARKER[1:]}")
    if not found["Account"] or not (confirmed or input("Delete them? [y/N] ").strip().lower() == "y"):
        print("Nothing deleted")
        return
    for sobject, ids in found.items():
        salesforce.delete(sobject, ids)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--accounts", type=int, default=100, help="number of accounts to add (default: 100)")
    parser.add_argument("--seed", type=int, help="makes the generated data repeatable")
    parser.add_argument("--dry-run", action="store_true", help="print a sample, and change nothing")
    parser.add_argument("--delete", action="store_true", help="delete what this script added")
    parser.add_argument("--yes", action="store_true", help="delete without asking")
    arguments = parser.parse_args()
    if not 1 <= arguments.accounts <= 2000:
        parser.error("--accounts must be from 1 to 2000")
    random.seed(arguments.seed)
    salesforce = Salesforce()
    print(f"Organization: {salesforce.url}")
    if arguments.delete:
        delete(salesforce, arguments.yes)
    else:
        add(salesforce, arguments.accounts, arguments.dry_run)


if __name__ == "__main__":
    main()
