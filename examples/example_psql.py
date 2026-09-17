import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import urllib.parse

from DBDuck import UDOM

db_pass = urllib.parse.quote_plus("user@123")
# print(db_pass)
db = UDOM(
    db_type="sql",
    db_instance="postgres",
    # Use an existing database name in URL
    url="postgresql+psycopg2://username:pass@localhost:5432/dbduck",
    
)

# print(db.create("Customer", {"name": "Example User", "age": 23, "active": True}))
# print(db.find("Customer", where={"active": True}, limit=5))
# # print(db.delete("Customer", where={"name": "Example User"}))
db.create
print(db.ping())
