#!/usr/bin/env python3
"""Creates three custom objects in a Salesforce test organization, and adds mock records to them.

  Account -> Project__c -> Work_Log__c
  Account -> Subscription__c

Run salesforce_mock_data.py first: the records belong to the accounts it adds, and Salesforce deletes them together
with those accounts. Objects that exist already are left as they are, and each run adds more records.
The user that the client runs as needs the permission Customize Application. To remove the objects, use Setup > Object Manager.

All fields are required or master-detail: Salesforce shows those to everyone who can read the object, so no field permission
has to be granted. Uses the settings of salesforce_mock_data.py, and only the Python standard library.
"""
import random
import sys
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from xml.etree import ElementTree
from xml.sax.saxutils import escape

from salesforce_mock_data import COUNTRIES, MARKER, Salesforce, rounded

NAMESPACE = "http://soap.sforce.com/2006/04/metadata"
STATUSES = ["Planned", "In Progress", "On Hold", "Completed"]
PLANS = {"Starter": 29, "Business": 59, "Enterprise": 99}  # USD for each seat and month
PROJECTS = ["Data Warehouse Rollout", "CRM Integration", "Reporting Portal", "Cloud Migration", "Security Review", "Mobile App Launch"]
ACTIVITIES = ["Requirements workshop", "Data model design", "Pipeline development", "Testing", "User training", "Status meeting"]


def field(name, kind, **options):
    return {"fullName": f"{name}__c", "label": name.replace("_", " "), "required": "true", "type": kind, **options}


def parent(name, target, relationship):
    return {"fullName": f"{name}__c", "label": name, "referenceTo": target, "relationshipName": relationship, "relationshipOrder": "0", "type": "MasterDetail"}


def picklist(name, values):
    return field(name, "Picklist", valueSet={"restricted": "true", "valueSetDefinition": {
        "sorted": "false", "value": [{"fullName": value, "default": "false", "label": value} for value in values]}})


# name: (label, plural label, name field, fields)
OBJECTS = {
    "Project__c": ("Project", "Projects", {"label": "Project Name", "type": "Text"}, [
        parent("Account", "Account", "Projects"), picklist("Status", STATUSES), field("Budget", "Currency", precision=16, scale=2),
        field("Start_Date", "Date")]),
    "Subscription__c": ("Subscription", "Subscriptions", {"displayFormat": "SUB-{00000}", "label": "Subscription Number", "type": "AutoNumber"}, [
        parent("Account", "Account", "Subscriptions"), picklist("Plan", PLANS), field("Seats", "Number", precision=6, scale=0),
        field("Monthly_Fee", "Currency", precision=12, scale=2), field("Renewal_Date", "Date")]),
    "Work_Log__c": ("Work Log", "Work Logs", {"displayFormat": "LOG-{00000}", "label": "Log Number", "type": "AutoNumber"}, [
        parent("Project", "Project__c", "Work_Logs"), field("Consultant", "Text", length=80), field("Activity", "Text", length=120),
        field("Hours", "Number", precision=5, scale=2), field("Logged_At", "DateTime")]),
}


def xml(name, value):
    if isinstance(value, list):
        return "".join(xml(name, item) for item in value)
    # The service expects fullName first, and the other elements in alphabetical order
    content = "".join(xml(k, value[k]) for k in sorted(value, key=lambda k: (k != "fullName", k))) if isinstance(value, dict) else escape(str(value))
    return f"<{name}>{content}</{name}>"


def create_object(salesforce, name):
    label, plural, name_field, fields = OBJECTS[name]
    definition = {"fullName": name, "deploymentStatus": "Deployed", "description": "Mock object for testing the Trino connector", "fields": fields,
                  "label": label, "nameField": name_field, "pluralLabel": plural, "sharingModel": "ControlledByParent"}
    content = xml("metadata", definition).removeprefix("<metadata>").removesuffix("</metadata>")
    token = salesforce.headers["Authorization"].removeprefix("Bearer ")
    body = (f'<e:Envelope xmlns:e="http://schemas.xmlsoap.org/soap/envelope/" xmlns:x="http://www.w3.org/2001/XMLSchema-instance"><e:Header>'
            f'<SessionHeader xmlns="{NAMESPACE}"><sessionId>{escape(token)}</sessionId></SessionHeader></e:Header><e:Body>'
            f'<createMetadata xmlns="{NAMESPACE}"><metadata x:type="CustomObject">{content}</metadata></createMetadata></e:Body></e:Envelope>')
    request = urllib.request.Request(f"{salesforce.url}/services/Soap/m/62.0", body.encode(), {"Content-Type": "text/xml; charset=UTF-8", "SOAPAction": '""'})
    try:
        with urllib.request.urlopen(request, timeout=120, context=salesforce.tls) as response:
            result = ElementTree.parse(response)
    except urllib.error.HTTPError as e:
        sys.exit(f"Cannot create {name}: {ElementTree.fromstring(e.read()).findtext('.//faultstring')}")
    if result.findtext(f".//{{{NAMESPACE}}}success") != "true":
        sys.exit(f"Cannot create {name}: {[e.text for e in result.iter(f'{{{NAMESPACE}}}message')]}")
    print(f"  {name}: created")


def main():
    if len(sys.argv) > 1:
        sys.exit(__doc__)
    salesforce = Salesforce()
    print(f"Organization: {salesforce.url}")
    accounts = [record["Id"] for record in salesforce.query(f"SELECT Id FROM Account WHERE Website LIKE '{MARKER}'")]
    if not accounts:
        sys.exit("There are no mock accounts. Run salesforce_mock_data.py first")
    existing = {sobject["name"] for sobject in salesforce.call("GET", "/services/data/v62.0/sobjects")["sobjects"]}
    for name in OBJECTS:
        if name in existing:
            print(f"  {name}: exists")
        else:
            create_object(salesforce, name)

    today = date.today()
    projects = []
    for account in random.sample(accounts, max(1, len(accounts) * 6 // 10)):
        for project in random.sample(PROJECTS, random.choice([1, 1, 2])):
            status = random.choice(STATUSES)
            days = random.randint(7, 120) if status == "Planned" else -random.randint(60, 400)
            projects.append({"Name": project, "Account__c": account, "Status__c": status, "Budget__c": rounded(random.uniform(15_000, 400_000)),
                             "Start_Date__c": (today + timedelta(days)).isoformat()})
    subscriptions = []
    for account in random.sample(accounts, max(1, len(accounts) * 7 // 10)):
        plan, seats = random.choice(list(PLANS)), random.choice([5, 10, 25, 50, 100, 250])
        subscriptions.append({"Account__c": account, "Plan__c": plan, "Seats__c": seats, "Monthly_Fee__c": PLANS[plan] * seats,
                              "Renewal_Date__c": (today + timedelta(random.randint(10, 365))).isoformat()})
    project_ids = salesforce.create("Project__c", projects)
    salesforce.create("Subscription__c", subscriptions)

    consultants = [f"{random.choice(first)} {random.choice(last)}" for _, first, last, _, _ in COUNTRIES.values() for _ in range(2)]
    logs = []
    for project, project_id in zip(projects, project_ids):
        if project["Status__c"] == "Planned":
            continue  # no work was done yet
        start = datetime.fromisoformat(project["Start_Date__c"]).replace(tzinfo=timezone.utc)
        for _ in range(random.randint(2, 6)):
            logged_at = start + timedelta(days=random.randint(0, 55), hours=random.randint(8, 17), minutes=random.choice([0, 15, 30, 45]))
            logs.append({"Project__c": project_id, "Consultant__c": random.choice(consultants), "Activity__c": random.choice(ACTIVITIES),
                         "Hours__c": random.randint(2, 32) / 4, "Logged_At__c": logged_at.strftime("%Y-%m-%dT%H:%M:%S.000Z")})
    salesforce.create("Work_Log__c", logs)


if __name__ == "__main__":
    main()
