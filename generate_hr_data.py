"""
generate_hr_data.py
===================
Generates realistic HR employee records and publishes them to Pub/Sub.
Simulates the 3 million Kafka messages your pipeline processes daily.

Features:
  - Generates full employee JSON payloads (same structure your hierarchy parser handled)
  - Simulates inserts, updates, and deletes for SCD2 testing
  - Publishes in batches to Pub/Sub hr-events topic
  - Also writes a sample CSV for inspection

Run:
  pip install google-cloud-pubsub faker
  python sample_data/generate_hr_data.py --records 10000  (quick test)
  python sample_data/generate_hr_data.py --records 3000000 (full daily load)
"""

import json
import random
import hashlib
import argparse
from datetime import datetime, timedelta, date
from faker import Faker
from google.cloud import pubsub_v1

fake = Faker()
Faker.seed(42)
random.seed(42)

# ---- CONFIG ----
PROJECT_ID  = "hrdata-gcp-project"
TOPIC_ID    = "hr-events"
BATCH_SIZE  = 1000   # Pub/Sub batch publish size
# ----------------

# Reference data pools (mimics real HR system master data)
BUSINESS_UNITS    = ["CORP", "TECH", "SALES", "OPS", "FINANCE", "HR", "LEGAL", "MKTG"]
DEPARTMENTS       = {
    "CORP":    ["Executive", "Strategy", "Governance"],
    "TECH":    ["Engineering", "Architecture", "DevOps", "QA", "Data"],
    "SALES":   ["Inside Sales", "Field Sales", "Pre-Sales", "Account Mgmt"],
    "OPS":     ["Supply Chain", "Logistics", "Procurement", "Facilities"],
    "FINANCE": ["Accounting", "FP&A", "Treasury", "Tax", "Audit"],
    "HR":      ["Talent Acquisition", "HRBP", "Compensation", "L&D"],
    "LEGAL":   ["Corporate", "Employment", "Compliance", "IP"],
    "MKTG":    ["Brand", "Digital", "Content", "Analytics"],
}
JOB_CODES = ["IC1","IC2","IC3","IC4","M1","M2","M3","D1","D2","VP","SVP","EVP","C-SUITE"]
GRADES    = ["G1","G2","G3","G4","G5","G6","G7","G8","G9","G10"]
LOCATIONS = [
    ("NYC","New York","NY","US","10001"),
    ("CHI","Chicago","IL","US","60601"),
    ("SF","San Francisco","CA","US","94105"),
    ("AUS","Austin","TX","US","78701"),
    ("BOS","Boston","MA","US","02101"),
    ("ATL","Atlanta","GA","US","30301"),
    ("DAL","Dallas","TX","US","75201"),
    ("SEA","Seattle","WA","US","98101"),
]
CURRENCIES = ["USD","EUR","GBP","CAD","AUD","SGD","INR"]
PAY_FREQS  = ["BIWEEKLY","MONTHLY","SEMIMONTHLY","WEEKLY"]
BENEFIT_PLANS = ["PPO_GOLD","PPO_SILVER","HMO_BASIC","HDHP","INTL_PLAN"]
WORK_SCHEDULES = ["STANDARD_40","FLEX_40","PARTTIME_20","PARTTIME_30","COMPRESSED_4x10"]


def generate_employee_id():
    """Generates realistic employee IDs like E0012345"""
    return f"E{random.randint(1000000, 9999999)}"


def generate_employee_record(emplid=None, last_modified_date=None, action="INSERT"):
    """
    Generates one full HR employee JSON payload.
    This is the JSON your hierarchy parser was parsing in Pipeline 2.
    Structure matches a typical PeopleSoft/Workday export format.
    """
    if emplid is None:
        emplid = generate_employee_id()

    bu = random.choice(BUSINESS_UNITS)
    dept_name = random.choice(DEPARTMENTS[bu])
    loc = random.choice(LOCATIONS)
    job_code = random.choice(JOB_CODES)
    grade = random.choice(GRADES)

    hire_date = fake.date_between(start_date=date(2000, 1, 1), end_date=date(2024, 1, 1))
    term_date  = None
    emp_status = "ACTIVE"
    if action == "DELETE":
        term_date  = fake.date_between(start_date=hire_date, end_date=date.today()).isoformat()
        emp_status = "TERMINATED"

    if last_modified_date is None:
        # Simulate a delta window: modified in last 24 hours
        last_modified_date = datetime.utcnow() - timedelta(
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59)
        )

    mgr_id = f"E{random.randint(1000000, 9999999)}"

    # This nested JSON structure is what your hierarchy parser handled
    record = {
        "messageHeader": {
            "messageType":   "HR_EMPLOYEE_SYNC",
            "sourceSystem":  "HRMS",
            "messageVersion": "2.1",
            "action":        action,   # INSERT | UPDATE | DELETE
        },
        "employeeData": {
            "coreIdentity": {
                "emplid":            emplid,
                "nationalId":        fake.ssn(),
                "lastModifiedDate":  last_modified_date.isoformat() + "Z",
            },
            "personalInfo": {
                "firstName":         fake.first_name(),
                "lastName":          fake.last_name(),
                "middleName":        fake.first_name() if random.random() > 0.5 else None,
                "dateOfBirth":       fake.date_of_birth(minimum_age=22, maximum_age=65).isoformat(),
                "gender":            random.choice(["M", "F", "NB", "UNSPECIFIED"]),
                "maritalStatus":     random.choice(["SINGLE","MARRIED","DIVORCED","WIDOWED"]),
                "nationality":       fake.country_code(),
            },
            "employmentInfo": {
                "employeeStatus":    emp_status,
                "hireDate":          hire_date.isoformat(),
                "terminationDate":   term_date,
                "jobCode":           job_code,
                "jobTitle":          fake.job(),
                "businessUnit":      bu,
                "departmentId":      f"DEPT{random.randint(1000,9999)}",
                "departmentName":    dept_name,
                "locationCode":      loc[0],
                "locationName":      loc[1],
                "companyCode":       f"CO{random.randint(100,999)}",
                "flsaStatus":        random.choice(["EXEMPT","NON_EXEMPT"]),
                "fte":               round(random.choice([1.0, 1.0, 1.0, 0.8, 0.6, 0.5]), 1),
                "workSchedule":      random.choice(WORK_SCHEDULES),
            },
            "compensationInfo": {
                "annualSalary":      round(random.uniform(35000, 350000), 2),
                "currencyCode":      random.choice(CURRENCIES),
                "payFrequency":      random.choice(PAY_FREQS),
                "grade":             grade,
                "costCenter":        f"CC{random.randint(10000, 99999)}",
                "projectCode":       f"PR{random.randint(1000, 9999)}" if random.random() > 0.6 else None,
            },
            "orgHierarchy": {
                "managerId":         mgr_id,
                "managerName":       f"{fake.first_name()} {fake.last_name()}",
                "orgLevel1":         bu,
                "orgLevel2":         dept_name,
                "orgLevel3":         f"Team_{random.randint(1, 20)}",
            },
            "contactInfo": {
                "workEmail":         fake.company_email(),
                "workPhone":         fake.phone_number(),
                "homeAddressLine1":  fake.street_address(),
                "homeCity":          loc[1],
                "homeState":         loc[2],
                "homeCountry":       loc[3],
                "homePostalCode":    loc[4],
            },
            "benefitsInfo": {
                "benefitPlan":       random.choice(BENEFIT_PLANS),
                "unionCode":         f"UN{random.randint(100,999)}" if random.random() > 0.8 else None,
            },
        }
    }
    return record


def compute_md5(record: dict) -> str:
    """
    MD5 hash of all business fields — same logic as your SCD2 Pipeline 3
    router condition: if MD5 differs → UPDATE
    """
    emp = record.get("employeeData", {})
    # Flatten all nested values into a sorted string for deterministic hash
    flat = json.dumps(emp, sort_keys=True, default=str)
    return hashlib.md5(flat.encode()).hexdigest()


def publish_to_pubsub(records: list, publisher, topic_path: str):
    """
    Batch-publishes employee records to Pub/Sub.
    Each message = one employee JSON (same as your Kafka message).
    """
    futures = []
    for record in records:
        msg_bytes = json.dumps(record).encode("utf-8")
        # Add message attributes (like Kafka headers)
        attrs = {
            "action":        record["messageHeader"]["action"],
            "source_system": record["messageHeader"]["sourceSystem"],
            "emplid":        record["employeeData"]["coreIdentity"]["emplid"],
        }
        future = publisher.publish(topic_path, data=msg_bytes, **attrs)
        futures.append(future)
    # Wait for all in batch
    for f in futures:
        f.result()


def generate_and_publish(total_records: int, dry_run: bool = False):
    """
    Main function: generates records and publishes to Pub/Sub.

    Distribution (mimics real daily delta):
      - 70% INSERT  (new hires, new records)
      - 25% UPDATE  (salary changes, promotions, address updates)
      - 5%  DELETE  (terminations)
    """
    print(f"Generating {total_records:,} HR records...")
    print(f"Dry run: {dry_run}")
    print("")

    if not dry_run:
        publisher  = pubsub_v1.PublisherClient()
        topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)
        print(f"Publishing to: {topic_path}")

    # Action distribution
    actions = (
        ["INSERT"] * 70 +
        ["UPDATE"] * 25 +
        ["DELETE"] * 5
    )

    # Pre-generate a pool of emplids so UPDATEs reference existing employees
    existing_emplids = [generate_employee_id() for _ in range(max(1000, total_records // 10))]

    batch = []
    stats = {"INSERT": 0, "UPDATE": 0, "DELETE": 0}
    sample_records = []

    for i in range(total_records):
        action = random.choice(actions)

        if action in ("UPDATE", "DELETE"):
            emplid = random.choice(existing_emplids)
        else:
            emplid = generate_employee_id()

        record = generate_employee_record(emplid=emplid, action=action)
        # Attach MD5 for reference
        record["_md5"] = compute_md5(record)

        batch.append(record)
        stats[action] += 1

        # Save first 5 as samples
        if i < 5:
            sample_records.append(record)

        # Publish in batches
        if len(batch) >= BATCH_SIZE:
            if not dry_run:
                publish_to_pubsub(batch, publisher, topic_path)
            batch = []

            if i % 50000 == 0:
                pct = (i / total_records) * 100
                print(f"  Progress: {i:>9,} / {total_records:,}  ({pct:.1f}%)")

    # Flush remaining
    if batch and not dry_run:
        publish_to_pubsub(batch, publisher, topic_path)

    # Save sample to file for inspection
    with open("sample_data/sample_hr_records.json", "w") as f:
        json.dump(sample_records, f, indent=2, default=str)

    print("")
    print("=" * 50)
    print(f"Done! {total_records:,} records {'generated' if dry_run else 'published'}")
    print(f"  INSERTs : {stats['INSERT']:>8,}")
    print(f"  UPDATEs : {stats['UPDATE']:>8,}")
    print(f"  DELETEs : {stats['DELETE']:>8,}")
    print(f"Sample records saved → sample_data/sample_hr_records.json")
    print("=" * 50)


def generate_metadata_message(pipeline_name: str, status: str,
                               records_read: int = 0, records_written: int = 0):
    """
    Generates a metadata message for the hr-metadata Pub/Sub topic.
    This is the dependency job equivalent — consumed by Airflow sensor.
    """
    return {
        "pipelineName":    pipeline_name,
        "status":          status,
        "recordsRead":     records_read,
        "recordsWritten":  records_written,
        "deltaCutoffTs":   (datetime.utcnow() - timedelta(days=1)).isoformat() + "Z",
        "eventTimestamp":  datetime.utcnow().isoformat() + "Z",
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate and publish HR sample data")
    parser.add_argument("--records",  type=int, default=10000,   help="Number of records to generate")
    parser.add_argument("--dry-run",  action="store_true",       help="Generate only, don't publish to Pub/Sub")
    args = parser.parse_args()

    generate_and_publish(args.records, dry_run=args.dry_run)
